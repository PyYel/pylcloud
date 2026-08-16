from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .src.AWSBedrockKnowledgeBase import AWSBedrockKnowledgeBase
    from .src.AWSBedrockModels import AWSBedrockModels
    from .src.AWSECR import AWSECR
    from .src.AWSTranscribe import AWSTranscribe

_LAZY_IMPORTS = {
    "AWSBedrockKnowledgeBase": ".src.AWSBedrockKnowledgeBase",
    "AWSBedrockModels": ".src.AWSBedrockModels",
    "AWSECR": ".src.AWSECR",
    "AWSTranscribe": ".src.AWSTranscribe",
}

_EXTRAS = {
    "AWSBedrockKnowledgeBase": "storage",
    "AWSBedrockModels": "storage",
    "AWSECR": "storage",
    "AWSTranscribe": "storage",
}

__all__ = list(_LAZY_IMPORTS)


def __getattr__(name):
    module_path = _LAZY_IMPORTS.get(name)
    if module_path is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    try:
        module = import_module(module_path, __name__)
    except ImportError as e:
        extra = _EXTRAS.get(name)
        if extra is None:
            raise
        raise ImportError(
            f"{name} requires the '{extra}' extra: pip install pylcloud[{extra}]"
        ) from e
    value = getattr(module, name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
