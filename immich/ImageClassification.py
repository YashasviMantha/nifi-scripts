import base64
import json

from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import PropertyDescriptor, StandardValidators, ExpressionLanguageScope
from nifiapi.relationship import Relationship
import requests

HTTP_TIMEOUT_SECONDS = 300

class ImmichClassification(FlowFileTransform):
    class Java:
        implements = ['org.apache.nifi.python.processor.FlowFileTransform']
    class ProcessorDetails:
        version = '0.0.6-beta'
    
    LLM_API_URL = PropertyDescriptor(
        name="LLM API Endpoint",
        description="LiteLLM (OpenAI-compatible) base URL, e.g. http://litellm:4000 or http://litellm:4000/v1. '/chat/completions' is appended if missing.",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES
    )

    LLM_API_TOKEN = PropertyDescriptor(
        name="LLM API Token",
        description="LiteLLM API key (sent as a Bearer token), sourced from a Parameter Context",
        required=True,
        sensitive=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR]
    )

    LLM_MODEL_NAME = PropertyDescriptor(
        name="Classification Model Name",
        description="Name of the model to use for classification",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR]
    )

    LLM_PROMPT = PropertyDescriptor(
        name="Prompt",
        description="Prompt to use for classification",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR]
    )

    IMMICH_TOKEN = PropertyDescriptor(
        name="Immich Token",
        description="Immich API key; needs asset.view, album.read and albumAsset.create permissions",
        required=True,
        sensitive=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR]
    )

    IMMICH_API_ENDPOINT = PropertyDescriptor(
        name="Immich API Endpoint",
        description="Endpoint URL for Immich API",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES
    )

    ALBUM_NAME = PropertyDescriptor(
        name="Album Name",
        description="Name of the Immich album that images are added to; resolved to an album ID when the processor is scheduled",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR]
    )

    REL_YES = Relationship(
        name="yes",
        description="Images the model classified as matching; they are also added to the album",
    )

    REL_NO = Relationship(
        name="no",
        description="Images the model classified as not matching",
    )

    def __init__(self, **kwargs):
        pass

    def getRelationships(self):
        # Custom relationships must be declared; success/failure/original are built in
        return [self.REL_YES, self.REL_NO]

    def getPropertyDescriptors(self):
        return [
            self.LLM_API_URL,
            self.LLM_API_TOKEN,
            self.LLM_MODEL_NAME,
            self.LLM_PROMPT,
            self.IMMICH_API_ENDPOINT,
            self.IMMICH_TOKEN,
            self.ALBUM_NAME,
        ]

    def onScheduled(self, context):
        self.llm_api_url = context.getProperty(self.LLM_API_URL).evaluateAttributeExpressions().getValue().rstrip("/")
        self.llm_api_token = context.getProperty(self.LLM_API_TOKEN).getValue()
        self.llm_model_name = context.getProperty(self.LLM_MODEL_NAME).getValue()
        self.llm_prompt = context.getProperty(self.LLM_PROMPT).getValue()
        self.immich_api_endpoint = context.getProperty(self.IMMICH_API_ENDPOINT).evaluateAttributeExpressions().getValue().rstrip('/')
        self.immich_token = context.getProperty(self.IMMICH_TOKEN).getValue()
        self.album_name = context.getProperty(self.ALBUM_NAME).getValue()
        self.album_id = self.resolve_album_id(self.album_name)

    def resolve_album_id(self, album_name):
        response = requests.get(
            f"{self.immich_api_endpoint}/api/albums",
            headers={"x-api-key": self.immich_token},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        albums = response.json()
        for album in albums:
            if album.get("albumName") == album_name:
                return album.get("id")
        available = sorted(repr(album.get("albumName")) for album in albums)
        raise ValueError(
            f"Album with name {album_name!r} not found (exact, case-sensitive match). "
            f"Albums visible to this API key: {', '.join(available) or 'none'}"
        )

    def get_chat_completions_url(self):
        url = self.llm_api_url
        if not url.endswith("/chat/completions"):
            url = f"{url}/chat/completions"
        return url

    def classify_image(self, base_64_img):
        # OpenAI-compatible payload, as accepted by the LiteLLM proxy
        messages = [{
            "role": "user",
            "content": [
                {"type": "text", "text": self.llm_prompt},
                {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{base_64_img}"}},
            ],
        }]
        resp = requests.post(
            self.get_chat_completions_url(),
            headers={
                "Authorization": f"Bearer {self.llm_api_token}",
                "Content-Type": "application/json",
            },
            json={"model": self.llm_model_name, "messages": messages, "stream": False},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        resp.raise_for_status()
        content = resp.json()["choices"][0]["message"].get("content")
        if not content:
            raise ValueError(f"LLM returned no content: {resp.text[:1000]}")
        return content

    def pull_asset_preview(self, asset_id):
        # Immich-generated JPEG preview (~1440px by default); requires the asset.view permission
        response = requests.get(
            f"{self.immich_api_endpoint}/api/assets/{asset_id}/thumbnail",
            params={"size": "preview"},
            headers={"x-api-key": self.immich_token},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        return response.content

    def add_asset_to_album(self, asset_id):
        # addAssetsToAlbums: https://api.immich.app/endpoints/albums/addAssetsToAlbums
        response = requests.put(
            f"{self.immich_api_endpoint}/api/albums/assets",
            headers={"x-api-key": self.immich_token},
            json={"albumIds": [self.album_id], "assetIds": [asset_id]},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        result = response.json()
        # Immich returns 200 with success=false on failure; an asset already in the album is not an error
        if not result.get("success") and result.get("error") != "duplicate":
            raise RuntimeError(f"Immich failed to add asset to album: {result}")
        return result

    def transform(self, context, flowfile):
        asset_file_name = None
        try:
            flowfile_data = json.loads(flowfile.getContentsAsBytes().decode('utf-8'))
            asset_id = flowfile_data['data']['asset']['id']
            asset_file_name = flowfile_data['data']['asset']['originalFileName'].lower()

            if not asset_file_name.endswith(("heic", "heif", "jpg", "jpeg", "png", "webp", "avif", "tif", "tiff", "dng", "raw", "cr2", "nef", "arw")):
                return self.fail(f"Unsupported image type: {asset_file_name}", asset_file_name)

            image_bytes = self.pull_asset_preview(asset_id)
            image_bytes_base64 = base64.b64encode(image_bytes).decode("utf-8")
            model_response = self.classify_image(image_bytes_base64)
            classification_result = model_response.strip().lower() == 'yes'

            album_response = self.add_asset_to_album(asset_id) if classification_result else None

            # Output = input payload + one appended entry per stage, so yes/no can feed another ImmichClassification
            classifications = flowfile_data.setdefault("classifications", [])
            if not isinstance(classifications, list):
                raise ValueError("'classifications' in input must be a list")
            classifications.append({
                "stage": len(classifications) + 1,
                "model": self.llm_model_name,
                "prompt": self.llm_prompt,
                "model_response": model_response,
                "classification_result": classification_result,
                "added_to_album": classification_result,
                "album_name": self.album_name,
                "album_id": self.album_id,
                "album_response": album_response,
            })
            # Attributes can only be set via the result; the input flowfile is read-only
            return FlowFileTransformResult(
                relationship="yes" if classification_result else "no",
                contents=json.dumps(flowfile_data, indent=2),
                attributes={
                    "mime.type": "application/json",
                    "immich.asset.id": asset_id,
                    "classification.result": str(classification_result).lower(),
                    "classification.model": self.llm_model_name,
                    "classification.album": self.album_name,
                    "classification.stage": str(len(classifications)),
                },
            )
        except Exception as e:
            detail = f"{type(e).__name__}: {e}"
            response = getattr(e, "response", None)
            if response is not None:
                detail += f" | response body: {response.text[:1000]}"
            return self.fail(detail, asset_file_name)

    def fail(self, message, asset_file_name):
        self.logger.error(f"ImmichClassification failed for '{asset_file_name}': {message}")
        # Original content is kept unchanged on failure; error details go into attributes
        return FlowFileTransformResult(
            relationship="failure",
            attributes={"error.message": message[:4000]},
        )


