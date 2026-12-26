from pydantic import BaseModel, ConfigDict # Field removed
from typing import List, Dict, Any, Optional, Union, Literal

# Define data models
class ImageUrl(BaseModel):
    url: str

class ContentPartImage(BaseModel):
    type: Literal["image_url"]
    image_url: ImageUrl

class ContentPartText(BaseModel):
    type: Literal["text"]
    text: str

class OpenAIMessage(BaseModel):
    role: str
    content: Union[str, List[Union[ContentPartText, ContentPartImage, Dict[str, Any]]], None] = None # Allow content to be None for tool calls
    name: Optional[str] = None  # For tool role, the name of the tool
    tool_calls: Optional[List[Dict[str, Any]]] = None  # For assistant messages requesting tool calls
    tool_call_id: Optional[str] = None  # For tool role, the ID of the tool call

TEXT_TOOLS = {"corridor_submit_story", "output_everything_here"}


class OpenAIRequest(BaseModel):
    model: str
    messages: List[OpenAIMessage]
    temperature: Optional[float] = 1.0
    max_tokens: Optional[int] = None
    top_p: Optional[float] = 1.0
    top_k: Optional[int] = None
    stream: Optional[bool] = False
    stop: Optional[List[str]] = None
    presence_penalty: Optional[float] = None
    frequency_penalty: Optional[float] = None
    seed: Optional[int] = None
    logprobs: Optional[int] = None
    response_logprobs: Optional[bool] = None
    n: Optional[int] = None  # Maps to candidate_count in Vertex AI
    tools: Optional[List[Dict[str, Any]]] = None
    tool_choice: Optional[Union[str, Dict[str, Any]]] = None

    # Allow extra fields to pass through without causing validation errors
    model_config = ConfigDict(extra='allow')

    def text_output_tool(self) -> Optional[str]:
        """Identify a single declared text envelope, never a general function."""
        choice = self.tool_choice
        if isinstance(choice, dict):
            fn = choice.get("function")
            if (choice.get("type") != "function" or not isinstance(fn, dict)
                    or not isinstance(fn.get("name"), str) or fn["name"] not in TEXT_TOOLS):
                return None
            target = fn["name"]
        elif choice in (None, "auto", "required"):
            target = None
        else:
            return None
        found = None
        for tool in self.tools or []:
            fn = tool.get("function")
            if tool.get("type") != "function" or not isinstance(fn, dict):
                continue
            name = fn.get("name")
            if not isinstance(name, str) or name not in TEXT_TOOLS or (target and target != name):
                continue
            params = fn.get("parameters")
            props = params.get("properties") if isinstance(params, dict) else None
            if (found or not isinstance(props, dict) or params.get("type", "object") != "object"
                    or list(props) != ["content"]
                    or not isinstance(props["content"], dict) or props["content"].get("type") != "string"):
                return None
            found = name
        return found
