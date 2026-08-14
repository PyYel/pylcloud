

call .venv\Scripts\activate

call pip uninstall pylcloud -y

@REM call pip install "pylcloud[all] @ https://github.com/PyYel/pylcloud/archive/refs/heads/main.tar.gz"
call pip install ".[all]"
