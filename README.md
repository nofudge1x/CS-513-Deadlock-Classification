All commands assume you are in the root directory of this project.

It is reccomended to setup a `.venv` to seperate the environment from other projects you may have, this can be done by the following commands (on Windows 11, may vary for other OS)  
`python -m venv .venv`
`.venv\Scripts\Activate.ps1`

Install `uv` if you do not have it (required for all `uv` commands): `pip install uv`  
Install required dependencies: `uv sync`  
Get data: `uv run python data/get_games.py`  
Test if data is clean: `uv run python data/test_data.py`
You can view the data using pandas or Data Wrangler.  