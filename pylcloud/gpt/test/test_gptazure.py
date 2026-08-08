import os, sys
import pprint


from dotenv import load_dotenv

MODULE_DIR_PATH = os.path.dirname(os.path.dirname(__file__))
if __name__ == "__main__":
    sys.path.append(os.path.dirname(MODULE_DIR_PATH))

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(MODULE_DIR_PATH)), ".env"))

from gpt import GPTAzure

api = GPTAzure()

# EMBEDDING
print("\n==================================\nEMBEDDING")
response = api.return_embedding(
    model_name="bge-m3-cpu", prompt="this is about computer science"
)
pprint.pprint(response, depth=1)


# SIMPLE GENERATION CALL
print("\n==================================\nRETURN")
response = api.return_generation(
    model_name="Qwen2.5-0.5B-Instruct-cpu", user_prompt="hello world"
)
pprint.pprint(response, depth=1)


# STREAMING GENERATION CALL
print("\n==================================\nSTREAMING")
for chunk in api.yield_generation(
    model_name="Qwen2.5-0.5B-Instruct-cpu", user_prompt="test", thinking_allowed=True
):
    print(chunk)
    response = chunk
pprint.pprint(response)


# AGENT LOOP: dummy RAG example
print("\n==================================\nAGENT")
# Note: for MCP, this part should be a ``MCP_SERVER_HOST/tools`` route query
messages = [{"role": "user", "content": "print who you are"}]

TOOLS_SPEC = [
    {
        "toolSpec": {
            "name": "print",
            "description": "Print an input.",
            "inputSchema": {
                "json": {
                    "type": "object",
                    "properties": {
                        "kwarg": {
                            "type": "string",
                            "description": "The content to print.",
                        },
                    },
                },
                "required": ["kwarg"],
            },
        },
    }
]

model_name = "Qwen2.5-0.5B-Instruct-cpu"
result, details = api.return_agent(
    model_name=model_name,
    user_prompt="show me who you are",
    tools=TOOLS_SPEC,
    tool_handler=print,
    system_prompt="You are a helpful assistant with.",
    messages=messages,
)

pprint.pprint(result)

if result and details:

    import json

    with open(os.path.join(os.path.dirname(__file__), "agent.json"), "w") as f:
        json.dump(details["history"], f, indent=4)

    print(f"Iterations: {details['iterations']}")
    print(f"Usage: {result['usage']}")
    print(f"Cost: {api.compute_costs(model_name=model_name, usage=result['usage'])}")


# CUSTOM MODEL (vLLM)
print("\n==================================\nCUSTOM MODEL (vLLM)")

# Adds a model to he list of available models
api.available_models["custom-model-name"] = {
    "model_id": "Qwen2.5-0.5B-Instruct-cpu",  # litellm/vllm model id
    "thinking": False,
    "tooling": False,
}

response = api.return_generation(
    model_name="custom-model-name",
    user_prompt="you are a custom model hosted on litellm, do you know this tool?",
)
if response:
    pprint.pprint(response, depth=1)
