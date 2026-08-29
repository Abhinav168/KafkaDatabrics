
import os

from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient


# Load variables from .env
load_dotenv()

HOST = os.getenv("DATABRICKS_HOST")
TOKEN = os.getenv("DATABRICKS_TOKEN")
VOLUME_PATH = os.getenv("DATABRICKS_VOLUME_PATH")


def test_databricks_connection():
    print("Connecting to Databricks...")

    # Validate configuration
    if not HOST:
        raise RuntimeError("DATABRICKS_HOST is missing from .env")

    if not TOKEN:
        raise RuntimeError("DATABRICKS_TOKEN is missing from .env")

    if not VOLUME_PATH:
        print("Warning: DATABRICKS_VOLUME_PATH is not set")

    # Never print the actual token
    print("Host:", HOST)
    print("Token:", "SET")
    print("Volume:", VOLUME_PATH)

    try:
        # Create Databricks client
        client = WorkspaceClient(
            host=HOST,
            token=TOKEN
        )

        # Test authentication
        current_user = client.current_user.me()

        print("\n✅ Databricks connection successful!")
        print("User:", current_user.user_name)

    except Exception as e:
        print("\n❌ Databricks connection failed")
        print(type(e).__name__, ":", e)


if __name__ == "__main__":
    test_databricks_connection()
