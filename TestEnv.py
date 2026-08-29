import os
from dotenv import load_dotenv

load_dotenv()

print("HOST:", os.getenv("DATABRICKS_HOST"))
print("TOKEN:", "SET" if os.getenv("DATABRICKS_TOKEN") else "NOT SET")
print("VOLUME:", os.getenv("DATABRICKS_VOLUME_PATH"))