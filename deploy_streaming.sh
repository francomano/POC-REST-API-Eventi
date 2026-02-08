#!/bin/bash
set -euo pipefail

# Parametri
AWS_REGION="${AWS_REGION:-eu-central-1}"
if [ -z "${AWS_REGION}" ]; then
  echo "AWS_REGION is empty. Set AWS_REGION (e.g. eu-central-1) and retry." >&2
  exit 1
fi
STACK_NAME="${STACK_NAME:-POC-API-REST-Eventi}"
STAGE_NAME="${STAGE_NAME:-dev}"

REPO_NAME="${REPO_NAME:-lambda-custom-runtime-streaming-py}"
# Auto-bump tag unless explicitly set
IMAGE_TAG="${IMAGE_TAG:-}"
if [ -z "$IMAGE_TAG" ] || [ "$IMAGE_TAG" = "auto" ]; then
    IMAGE_TAG="v$(date +%Y%m%d-%H%M%S)"
fi
# PLATFORM will be detected automatically later if not provided
PLATFORM="${PLATFORM:-}"

TEMPLATE_FILE="${TEMPLATE_FILE:-template.yaml}"
BUILD_DIR="${BUILD_DIR:-.runtime_image_build}"

# Hardcode dei model id richiesti (possono essere sovrascritti esportando le env var)
# Impostati come default: Claude 3 Haiku e Amazon Nova Pro
BEDROCK_MODEL_FIRST="${BEDROCK_MODEL_FIRST:-amazon.nova-micro-v1:0}"
BEDROCK_MODEL_SECOND="${BEDROCK_MODEL_SECOND:-amazon.nova-micro-v1:0}"
BEDROCK_PROFILE_FIRST="${BEDROCK_PROFILE_FIRST:-}"
BEDROCK_PROFILE_SECOND="${BEDROCK_PROFILE_SECOND:-}"
BEDROCK_REGION="${BEDROCK_REGION:-us-east-1}"
export BEDROCK_MODEL_FIRST BEDROCK_MODEL_SECOND BEDROCK_PROFILE_FIRST BEDROCK_PROFILE_SECOND BEDROCK_REGION

# Check required commands (skopeo optional)
command -v aws >/dev/null || { echo "Missing 'aws' CLI in PATH." >&2; exit 1; }
command -v docker >/dev/null || { echo "Missing 'docker' in PATH." >&2; exit 1; }
if command -v skopeo >/dev/null; then
    SKOPEO_AVAILABLE=true
else
    SKOPEO_AVAILABLE=false
    echo "Note: 'skopeo' not found. The script will push with 'docker push' as a fallback." >&2
fi

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
ECR_URI="${ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"
IMAGE_URI="${ECR_URI}/${REPO_NAME}:${IMAGE_TAG}"

echo "Account: $ACCOUNT_ID"
echo "Region:  $AWS_REGION"
echo "Stack:   $STACK_NAME"
echo "Stage:   $STAGE_NAME"
echo "Repo:    $REPO_NAME"
echo "Image:   $IMAGE_URI"
echo "Platform:$PLATFORM"

if [ -z "$BEDROCK_PROFILE_FIRST" ] || [ -z "$BEDROCK_PROFILE_SECOND" ]; then
    echo "Warning: BEDROCK_PROFILE_FIRST and BEDROCK_PROFILE_SECOND are required (inference profile ARN/ID). Set them and retry." >&2
    exit 1
fi

# Ensure Docker daemon is accessible
if ! docker info >/dev/null 2>&1; then
    echo "Docker daemon not responding. Please start Docker (Docker Desktop, dockerd, or your container runtime) and retry." >&2
    exit 1
fi

# Auto-detect platform/arch if not provided
if [ -z "$PLATFORM" ]; then
    ARCH=$(uname -m)
    case "$ARCH" in
        x86_64) PLATFORM="linux/amd64" ;;
        aarch64|arm64) PLATFORM="linux/arm64" ;;
        *) PLATFORM="linux/amd64" ;;
    esac
fi
NATIVE_PLATFORM="$PLATFORM"

# 1) Crea repo se non esiste
aws ecr describe-repositories --repository-names "$REPO_NAME" --region "$AWS_REGION" > /dev/null 2>&1
if [ $? -ne 0 ]; then
  echo "Repository $REPO_NAME non trovato, lo creo..."
  aws ecr create-repository --repository-name "$REPO_NAME" --region "$AWS_REGION" >/dev/null
else
  echo "Repository $REPO_NAME già esistente"
fi

# 2) Login to ECR (avoid credential helper hangs by using a temp Docker config)
echo "Logging in to ECR..."
TMP_DOCKER_CONFIG="$(mktemp -d)"
AWS_ECR_PASSWORD="$(aws ecr get-login-password --region "$AWS_REGION")"
DOCKER_CONFIG="$TMP_DOCKER_CONFIG" docker login --username AWS --password-stdin "$ECR_URI" <<<"$AWS_ECR_PASSWORD"

# 3) Prepara build context
mkdir -p "$BUILD_DIR"

cat > "$BUILD_DIR/Dockerfile" <<'EOF'
FROM public.ecr.aws/amazonlinux/amazonlinux:2023

RUN dnf -y update && \
    dnf -y install python3 python3-pip && \
    dnf clean all

# Keep dependencies minimal: boto3 + requests
RUN pip3 install boto3==1.34.0 requests

WORKDIR /var/task
COPY runtime.py /var/task/runtime.py

CMD ["python3", "-u", "/var/task/runtime.py"]
EOF

cat > "$BUILD_DIR/runtime.py" <<'EOF'
import os, json, time, http.client, boto3

lambda_role = os.environ.get("LAMBDA_ROLE", "first")
RUNTIME_API = os.environ.get("AWS_LAMBDA_RUNTIME_API")
BEDROCK_MODEL_FIRST = os.environ.get("BEDROCK_MODEL_FIRST")
BEDROCK_MODEL_SECOND = os.environ.get("BEDROCK_MODEL_SECOND")
BEDROCK_PROFILE_FIRST = os.environ.get("BEDROCK_PROFILE_FIRST")
BEDROCK_PROFILE_SECOND = os.environ.get("BEDROCK_PROFILE_SECOND")
BEDROCK_REGION = os.environ.get("BEDROCK_REGION") or None

def conn():
    if not RUNTIME_API:
        raise RuntimeError("AWS_LAMBDA_RUNTIME_API is not set.")
    host, _, port = RUNTIME_API.partition(":")
    return http.client.HTTPConnection(host, int(port) if port else 80, timeout=300)

def get_next():
    c = conn()
    c.request("GET", "/2018-06-01/runtime/invocation/next")
    r = c.getresponse()
    event = r.read()
    req_id = r.getheader("Lambda-Runtime-Aws-Request-Id")
    if not req_id:
        raise RuntimeError("Missing request id")
    return req_id, event

def post_error(req_id, err):
    body = json.dumps({"errorType": type(err).__name__, "errorMessage": str(err)}).encode()
    c = conn()
    c.request("POST", f"/2018-06-01/runtime/invocation/{req_id}/error", body=body,
              headers={"Content-Type": "application/json"})
    c.getresponse().read()

def chunk(b: bytes) -> bytes:
    return f"{len(b):X}\r\n".encode() + b + b"\r\n"

def post_response_streaming(req_id: str, response_iterable):
    """Post response via streaming mode given an iterable of bytes."""
    c = conn()
    c.putrequest("POST", f"/2018-06-01/runtime/invocation/{req_id}/response")
    c.putheader("Lambda-Runtime-Function-Response-Mode", "streaming")
    c.putheader("Transfer-Encoding", "chunked")
    c.putheader("Content-Type", "application/octet-stream")
    c.endheaders()

    metadata = json.dumps({"statusCode": 200, "headers": {"Content-Type": "text/plain"}}).encode()
    delimiter = b"\x00" * 8
    c.send(chunk(metadata + delimiter))

    for part in response_iterable:
        if isinstance(part, str):
            part = part.encode()
        c.send(chunk(part))

    c.send(b"0\r\n\r\n")
    r = c.getresponse()
    r.read()

def bedrock_converse_stream(model_id, text_prompt):
    """Invoke Bedrock model via converse_stream and yield text deltas."""
    client = boto3.client('bedrock-runtime', region_name=BEDROCK_REGION)
    response = client.converse_stream(
        modelId=model_id,
        messages=[
            {
                "role": "user",
                "content": [{"text": text_prompt}],
            }
        ],
    )

    stream = response.get("stream")
    if not stream:
        raise RuntimeError("Missing stream in Bedrock response")

    for event in stream:
        if "contentBlockDelta" in event:
            delta = event["contentBlockDelta"].get("delta") or {}
            text = delta.get("text")
            if text:
                yield text.encode()

if lambda_role == "second":
    def handler_second(req_id, event):
        try:
            query = event.get("queryStringParameters") or {}
            mode = query.get("mode", "default")

            if BEDROCK_MODEL_SECOND:
                payload = {"input": {"text": f"mode={mode}"}}
                try:
                    model_or_profile = BEDROCK_PROFILE_SECOND or BEDROCK_MODEL_SECOND
                    stream_iter = bedrock_converse_stream(model_or_profile, f"mode={mode}")
                    post_response_streaming(req_id, stream_iter)
                    return
                except Exception as e:
                    # If bedrock fails, fallthrough to simple response
                    pass

            response_body = [
                f"Hello from SECOND Lambda ({mode})\n",
                "Streaming from second...\n",
                "Done.\n",
            ]
            post_response_streaming(req_id, response_body)
        except Exception as e:
            post_error(req_id, e)

    def main():
        while True:
            try:
                rid, ev = get_next()
                evt = json.loads(ev.decode())
                handler_second(rid, evt)
            except Exception as e:
                raise

    if __name__ == "__main__":
        main()

else:
    # First Lambda
    def parse_mode(event_bytes: bytes) -> str:
        try:
            evt = json.loads(event_bytes.decode())
            qs = evt.get("queryStringParameters") or {}
            if qs.get("mode"):
                return qs["mode"]
            if "mode" in evt:
                return evt["mode"]
            return "direct"
        except Exception:
            return "direct"

    def parse_use_second(event_bytes: bytes) -> bool:
        try:
            evt = json.loads(event_bytes.decode())
            qs = evt.get("queryStringParameters") or {}
            return qs.get("use_second") == "true"
        except Exception:
            return False

    def parse_prompt(event_bytes: bytes) -> str:
        try:
            evt = json.loads(event_bytes.decode())
            qs = evt.get("queryStringParameters") or {}
            if qs.get("prompt"):
                return qs["prompt"]
            if qs.get("q"):
                return qs["q"]
            body = evt.get("body")
            if body:
                if evt.get("isBase64Encoded"):
                    import base64
                    body = base64.b64decode(body).decode()
                # Try JSON body: {"prompt": "..."}
                try:
                    body_json = json.loads(body)
                    if isinstance(body_json, dict) and body_json.get("prompt"):
                        return body_json["prompt"]
                except Exception:
                    pass
                # Fallback: treat body as plain text
                return body
        except Exception:
            pass
        return "Hello"

    def stream_response_gateway(req_id: str, mode: str, use_second: bool, prompt: str):
        c = conn()
        c.putrequest("POST", f"/2018-06-01/runtime/invocation/{req_id}/response")
        c.putheader("Lambda-Runtime-Function-Response-Mode", "streaming")
        c.putheader("Transfer-Encoding", "chunked")
        c.putheader("Content-Type", "application/octet-stream")
        c.endheaders()

        metadata = json.dumps({"statusCode": 200, "headers": {"Content-Type": "text/plain"}}).encode()
        delimiter = b"\x00" * 8

        c.send(chunk(metadata + delimiter))

        if use_second:
            import requests
            try:
                lambda_client = boto3.client('lambda')
                url_config = lambda_client.get_function_url_config(FunctionName='streaming-custom-runtime-py-second')
                second_url = url_config['FunctionUrl']

                with requests.get(f"{second_url}?mode={mode}", stream=True) as r:
                    for line in r.iter_lines():
                        if line:
                            c.send(chunk(line + b"\n"))
            except Exception as e:
                c.send(chunk(f"Error calling second Lambda: {str(e)}\n".encode()))
        else:
            # If BEDROCK_MODEL_FIRST is configured, call Bedrock and stream its output
            if BEDROCK_MODEL_FIRST:
                try:
                    model_or_profile = BEDROCK_PROFILE_FIRST or BEDROCK_MODEL_FIRST
                    for b in bedrock_converse_stream(model_or_profile, prompt):
                        c.send(chunk(b))
                    c.send(b"0\r\n\r\n")
                    r = c.getresponse()
                    r.read()
                    return
                except Exception as e:
                    c.send(chunk(f"Error invoking Bedrock model: {str(e)}\n".encode()))

            for p in [b"TEST ELSE ", b"from ", b"Python custom runtime", b" (", mode.encode(), b")\n"]:
                c.send(chunk(p))
                time.sleep(0.5)

        c.send(b"0\r\n\r\n")
        r = c.getresponse()
        r.read()

    def main():
        while True:
            rid = None
            try:
                rid, ev = get_next()
                mode = parse_mode(ev)
                use_second = parse_use_second(ev)
                prompt = parse_prompt(ev)
                stream_response_gateway(rid, mode, use_second, prompt)
            except Exception as e:
                if rid:
                    post_error(rid, e)
                else:
                    raise

    if __name__ == "__main__":
        main()
EOF

# 4) Build immagine e LOAD nel daemon (single arch)
if [ "${FORCE_DOCKER_BUILD:-false}" = "true" ]; then
    echo "Build dell'immagine (docker build, FORCE_DOCKER_BUILD=true)..."
    docker build -t "$IMAGE_URI" "$BUILD_DIR"
else
    echo "Build dell'immagine (buildx --load)..."
    docker buildx build \
      --platform "$PLATFORM" \
      --load \
      -t "$IMAGE_URI" \
      "$BUILD_DIR"
fi

# 5) Push to ECR. Prefer skopeo for forcing v2s2 manifest, fallback to 'docker push'
echo "Push su ECR..."
ECR_PASSWORD="$(aws ecr get-login-password --region "$AWS_REGION")"

if [ "$SKOPEO_AVAILABLE" = true ] && [ "${FORCE_SKOPEO:-false}" = "true" ]; then
    echo "Using skopeo to copy with v2s2 format..."
    skopeo copy --format v2s2 \
        --dest-creds "AWS:${ECR_PASSWORD}" \
        "docker-daemon:${IMAGE_URI}" \
        "docker://${IMAGE_URI}"
else
    echo "Using docker push to push the image..."
    docker push "$IMAGE_URI"
fi

# 6) Check media type (deve essere docker v2)
echo "Verifica manifest media type su ECR..."
MEDIA_TYPE=$(aws ecr batch-get-image \
  --repository-name "$REPO_NAME" \
  --image-ids imageTag="$IMAGE_TAG" \
  --region "$AWS_REGION" \
  --query 'images[0].imageManifestMediaType' \
  --output text)
echo "  imageManifestMediaType=$MEDIA_TYPE"

if [[ "$MEDIA_TYPE" != "application/vnd.docker.distribution.manifest.v2+json" ]]; then
  echo "ERRORE: ancora non Docker v2 ($MEDIA_TYPE)." >&2
  exit 2
fi

# 7) Deploy CloudFormation
echo "Deploy stack CloudFormation..."

# Build parameter overrides (include Bedrock model ids if set in env)
PARAM_OVERRIDES=(StageName="$STAGE_NAME" ImageUri="$IMAGE_URI")
if [ -n "${BEDROCK_MODEL_FIRST:-}" ]; then
    PARAM_OVERRIDES+=(BedrockModelFirst="${BEDROCK_MODEL_FIRST}")
fi
if [ -n "${BEDROCK_MODEL_SECOND:-}" ]; then
    PARAM_OVERRIDES+=(BedrockModelSecond="${BEDROCK_MODEL_SECOND}")
fi
if [ -n "${BEDROCK_REGION:-}" ]; then
    PARAM_OVERRIDES+=(BedrockRegion="${BEDROCK_REGION}")
fi

aws cloudformation deploy \
    --stack-name "$STACK_NAME" \
    --template-file "$TEMPLATE_FILE" \
    --capabilities CAPABILITY_NAMED_IAM \
    --region "$AWS_REGION" \
    --parameter-overrides "${PARAM_OVERRIDES[@]}" >/dev/null

# 8) Output endpoint + apikey
API_ID="$(
  aws cloudformation describe-stack-resources \
    --stack-name "$STACK_NAME" \
    --region "$AWS_REGION" \
    --query "StackResources[?LogicalResourceId=='RestApi'].PhysicalResourceId" \
    --output text
)"
API_KEY_ID="$(
  aws cloudformation describe-stack-resources \
    --stack-name "$STACK_NAME" \
    --region "$AWS_REGION" \
    --query "StackResources[?LogicalResourceId=='ApiKey'].PhysicalResourceId" \
    --output text
)"
API_KEY_VALUE="$(
  aws apigateway get-api-key \
    --api-key "$API_KEY_ID" \
    --include-value \
    --region "$AWS_REGION" \
    --query "value" \
    --output text
)"

BASE_URL="https://${API_ID}.execute-api.${AWS_REGION}.amazonaws.com/${STAGE_NAME}"

echo
echo "Deployed:"
echo "  BASE_URL=${BASE_URL}"
echo "  API_KEY_VALUE=${API_KEY_VALUE}"
echo
echo "Test:"
echo "  curl -N -H \"x-api-key: ${API_KEY_VALUE}\" \"${BASE_URL}/stream?mode=direct\""
echo "  curl -N -H \"x-api-key: ${API_KEY_VALUE}\" \"${BASE_URL}/stream?use_second=true&mode=second\""
echo
