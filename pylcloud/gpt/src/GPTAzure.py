from __future__ import annotations

import base64
import os
from io import BytesIO
from typing import Any, Callable, List, Union, Optional, Generator, Literal
import json

from openai import OpenAI, AzureOpenAI

from .GPT import GPT, GPTMessage, GPTEmbedding, GPTAgentDetails
from pylcloud.logger import _config_logger


class GPTAzure(GPT):
    """
    An helper that simplifies calls to Azure OpenAI, standard OpenAI,
    and OpenAI-compatible APIs (LiteLLM, vLLM), matching the PyYel base class.
    """

    def __init__(self, **kwargs):
        """
        Initializes a self-contained connection to the OpenAI/Azure OpenAI API.
        """
        super().__init__()

        self.logger = _config_logger(logs_name="GPTAzure")

        self.available_models = {
            "chat-gpt-4o": {
                "model_id": os.getenv("AZURE_OPENAI_DEPLOYMENT_4O", "gpt-4o")
            },
            "chat-gpt-4": {"model_id": os.getenv("AZURE_OPENAI_DEPLOYMENT_4", "gpt-4")},
            "chat-gpt-3.5-turbo": {
                "model_id": os.getenv("AZURE_OPENAI_DEPLOYMENT_35", "gpt-3.5-turbo")
            },
            "text-embedding-3-small": {"model_id": "text-embedding-3-small"},
        }

        # Initialize client based on environment layout
        if os.getenv("AZURE_OPENAI_ENDPOINT") or os.getenv("AZURE_OPENAI_KEY"):
            self.client = AzureOpenAI(
                azure_endpoint=os.getenv("AZURE_OPENAI_ENDPOINT", ""),
                api_key=os.getenv("AZURE_OPENAI_KEY")
                or os.getenv("AZURE_OPENAI_API_KEY"),
                api_version=os.getenv("AZURE_OPENAI_API_VERSION", "2024-05-01-preview"),
            )
        else:
            self.client = OpenAI(
                api_key=os.getenv("OPENAI_API_KEY"),
                base_url=os.getenv("OPENAI_BASE_URL"),
            )

        # Supported models, with inference profiles for eu.
        # "thinking" flags which models support the thinking parameter.
        self.generative_models = {
            "qwen-2.5-0.5B-cpu": {
                "model_id": "Qwen2.5-0.5B-Instruct-cpu",
                "thinking": False,
                "tooling": False,
            },
        }

        # Will default to latest dimension for invalid dimension intput
        self.embedding_models = {
            "gbe-m3-cpu": {
                "model_id": "gbe-m3-cpu",
                "supported_dimensions": [1024, 512, 256],
            },
        }

        self.available_models = {**self.generative_models, **self.embedding_models}

        # See AWS pricing. Costs for eu-west-3 (Paris). Can be overwritten.
        self.costs = {
            "claude-4-sonnet": {
                "input_tokens": 0.003 * 1e-3,
                "output_tokens": 0.015 * 1e-3,
            },
        }

        return None

    def return_embedding(
        self,
        model_name: str,
        prompt: str,
        dimensions: int = 512,
    ) -> Optional[GPTEmbedding]:
        try:
            model_id = self.available_models.get(model_name, {"model_id": model_name})[
                "model_id"
            ]

            kwargs = {"model": model_id, "input": prompt}
            if "text-embedding-3" in model_id:
                kwargs["dimensions"] = dimensions

            response = self.client.embeddings.create(**kwargs)

            return {
                "model_name": model_name,
                "embedding": response.data[0].embedding,
                "usage": {
                    "input_tokens": response.usage.prompt_tokens,
                    "output_tokens": 0,
                },
            }
        except Exception as e:
            self.logger.error(f"Azure/OpenAI return_embedding error: {e}")
            return None

    def return_generation(
        self,
        model_name: str,
        user_prompt: str,
        system_prompt: str = "",
        messages: list[dict[str, Any]] = [],
        files: List[Union[str, BytesIO]] = [],
        max_tokens: int = 512,
        temperature: float = 0.9,
        top_p: float = 0.7,
        thinking_allowed: Optional[bool] = None,
        thinking_budget: int = 8000,
        thinking_effort: Literal["low", "medium", "high"] = "low",
    ) -> Optional[GPTMessage]:
        try:
            model_id = self.available_models.get(model_name, {"model_id": model_name})[
                "model_id"
            ]
            history = self._build_messages(user_prompt, system_prompt, messages, files)

            kwargs = self._build_openai_request(
                model_id=model_id,
                max_tokens=max_tokens,
                temperature=temperature,
                top_p=top_p,
                thinking_allowed=thinking_allowed,
                thinking_budget=thinking_budget,
                thinking_effort=thinking_effort,
            )

            response = self.client.chat.completions.create(messages=history, **kwargs)

            message_obj = response.choices[0].message
            raw_text = message_obj.content or ""

            thinking, raw_text = self.parse_model_output(raw_text)

            return {
                "model_name": model_name,
                "thinking": thinking,
                "text": raw_text,
                "usage": {
                    "input_tokens": (
                        response.usage.prompt_tokens if response.usage else 0
                    ),
                    "output_tokens": (
                        response.usage.completion_tokens if response.usage else 0
                    ),
                },
            }
        except Exception as e:
            self.logger.error(f"Azure/OpenAI return_generation error: {e}")
            return None

    def yield_generation(
        self,
        model_name: str,
        user_prompt: str,
        system_prompt: str = "",
        messages: list[dict[str, Any]] = [],
        files: List[Union[str, BytesIO]] = [],
        max_tokens: int = 512,
        temperature: float = 0.9,
        top_p: float = 0.7,
        thinking_allowed: Optional[bool] = None,
        thinking_budget: int = 8000,
        thinking_effort: Literal["low", "medium", "high"] = "low",
    ) -> Generator[Union[str, Optional[GPTMessage]]]:
        try:
            model_id = self.available_models.get(model_name, {"model_id": model_name})[
                "model_id"
            ]
            history = self._build_messages(user_prompt, system_prompt, messages, files)

            kwargs = self._build_openai_request(
                model_id=model_id,
                max_tokens=max_tokens,
                temperature=temperature,
                top_p=top_p,
                thinking_allowed=thinking_allowed,
                thinking_budget=thinking_budget,
                thinking_effort=thinking_effort,
            )

            stream = self.client.chat.completions.create(
                messages=history,
                stream=True,
                stream_options={"include_usage": True},
                **kwargs,
            )

            accumulated_text = ""
            accumulated_thinking = ""
            final_usage = {"input_tokens": 0, "output_tokens": 0}

            for chunk in stream:
                if chunk.choices:
                    delta = chunk.choices[0].delta

                    if delta.content:
                        accumulated_text += delta.content
                        yield delta.content

            accumulated_thinking, cleaned_text = self.parse_model_output(
                accumulated_text
            )

            yield {
                "model_name": model_name,
                "thinking": accumulated_thinking if accumulated_thinking else None,
                "text": cleaned_text,
                "usage": final_usage,
            }

        except Exception as e:
            self.logger.error(f"Azure/OpenAI yield_generation error: {e}")
            yield None

    def return_agent(
        self,
        model_name: str,
        user_prompt: str,
        tools: list[dict[str, Any]],
        tool_handler: Callable,
        system_prompt: str = "",
        messages: list[dict[str, Any]] = [],
        max_tokens: int = 1024,
        temperature: float = 0.9,
        top_p: float = 0.7,
        thinking_allowed: Optional[bool] = None,
        thinking_budget: int = 4000,
        thinking_effort: Literal["low", "medium", "high"] = "low",
        max_iterations: int = 10,
    ) -> tuple[Optional[GPTMessage], Optional[GPTAgentDetails]]:
        try:
            model_id = self.available_models.get(model_name, {"model_id": model_name})[
                "model_id"
            ]

            # Map Converse tools schema specifications to standard OpenAI tools formats
            openai_tools = []
            for tool in tools:
                if "toolSpec" in tool:
                    spec = tool["toolSpec"]
                    openai_tools.append(
                        {
                            "type": "function",
                            "function": {
                                "name": spec["name"],
                                "description": spec.get("description", ""),
                                "parameters": spec.get("inputSchema", {}).get(
                                    "json", {}
                                ),
                            },
                        }
                    )
                else:
                    openai_tools.append(tool)

            history = self._build_messages(user_prompt, system_prompt, messages, [])
            total_usage = {"input_tokens": 0, "output_tokens": 0}
            iterations = 0
            stop_reason: Literal["done", "max_tokens", "unexpected"] = "unexpected"

            kwargs = self._build_openai_request(
                model_id=model_id,
                max_tokens=max_tokens,
                temperature=temperature,
                top_p=top_p,
                thinking_allowed=thinking_allowed,
                thinking_budget=thinking_budget,
                thinking_effort=thinking_effort,
                tool_choice="auto",
            )

            for _ in range(max_iterations):
                response = self.client.chat.completions.create(
                    messages=history,
                    tools=openai_tools if openai_tools else None,  # type: ignore
                    **kwargs,
                )

                if response.usage:
                    total_usage["input_tokens"] += response.usage.prompt_tokens
                    total_usage["output_tokens"] += response.usage.completion_tokens

                assistant_message = response.choices[0].message

                # Format raw assistant message for internal history storage tracking
                history.append(
                    {"role": "assistant", "content": assistant_message.content or ""}
                )

                # Check finish reason to evaluate maximum token conditions
                if response.choices[0].finish_reason == "length":
                    stop_reason = "max_tokens"
                    break

                if not assistant_message.tool_calls:
                    stop_reason = "done"
                    raw_text = assistant_message.content or ""

                    thinking, raw_text = self.parse_model_output(raw_text)

                    gpt_message: GPTMessage = {
                        "model_name": model_name,
                        "thinking": thinking,
                        "text": raw_text,
                        "usage": total_usage,
                    }
                    gpt_agent_details: GPTAgentDetails = {
                        "iterations": iterations,
                        "history": history,
                        "stop_reason": stop_reason,
                    }
                    return gpt_message, gpt_agent_details

                iterations += 1
                for tool_call in assistant_message.tool_calls:
                    tool_name = tool_call.function.name
                    try:
                        tool_inputs = json.loads(tool_call.function.arguments)
                        tool_output = tool_handler(tool_name, tool_inputs)
                    except Exception as err:
                        tool_output = f"Error: {err}"

                    history.append(
                        {
                            "role": "user",
                            "content": f"Tool execution result for '{tool_name}': {tool_output}",
                        }
                    )

            # Hand over fallback object if edge or loop limit checks fail
            gpt_message: GPTMessage = {
                "model_name": model_name,
                "thinking": None,
                "text": "",
                "usage": total_usage,
            }
            gpt_agent_details: GPTAgentDetails = {
                "iterations": iterations,
                "history": history,
                "stop_reason": (
                    "max_tokens" if stop_reason == "max_tokens" else "unexpected"
                ),
            }
            return gpt_message, gpt_agent_details

        except Exception as e:
            self.logger.error(f"Azure/OpenAI return_agent loop error: {e}")
            return None, None

    def _build_openai_request(
        self,
        model_id: str,
        max_tokens: int,
        temperature: float,
        top_p: float,
        thinking_allowed: Optional[bool],
        thinking_budget: int,
        thinking_effort: str,
        tool_choice: Optional[str] = None,
    ) -> dict:
        """
        Build API options adapting parameters conditionally across OpenAI architectures.
        """
        kwargs: dict[str, Any] = {
            "model": model_id,
            "tool_choice": tool_choice,
        }

        # Handle modern OpenAI reasoning model configurations (o1, o3-mini)
        if model_id.startswith("o1") or model_id.startswith("o3"):
            if thinking_allowed is not False:
                kwargs["reasoning_effort"] = thinking_effort
            # Reasoning models natively manage maximum tokens via completion limits
            kwargs["max_completion_tokens"] = max_tokens
        else:
            kwargs["max_tokens"] = max_tokens
            kwargs["temperature"] = temperature
            kwargs["top_p"] = top_p

        return kwargs

    def _build_messages(
        self, user_prompt: str, system_prompt: str, messages: list, files: list
    ) -> list:
        payload = []
        if system_prompt:
            payload.append({"role": "system", "content": system_prompt})

        payload.extend(messages)

        user_content: List[dict[str, Any]] = []
        if files:
            for file_obj in files:
                if isinstance(file_obj, str):
                    try:
                        with open(file_obj, "rb") as f:
                            b64_bytes = base64.b64encode(f.read()).decode("utf-8")
                    except Exception:
                        continue
                elif isinstance(file_obj, BytesIO):
                    b64_bytes = base64.b64encode(file_obj.getvalue()).decode("utf-8")
                else:
                    continue

                user_content.append(
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:image/jpeg;base64,{b64_bytes}"},
                    }
                )

        user_content.append({"type": "text", "text": user_prompt})
        payload.append({"role": "user", "content": user_content})
        return payload
