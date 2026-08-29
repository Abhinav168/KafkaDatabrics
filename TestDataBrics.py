import os
from databricks.sdk import WorkspaceClient

print("Connecting to Databricks...")

try:
    w = WorkspaceClient(
        host=os.environ["DATABRICKS_HOST"],
        token=os.environ["DATABRICKS_TOKEN"]
    )

    me = w.current_user.me()

    print("✅ Connection successful!")
    print("User:", me.user_name)

except Exception as e:
    print("❌ Connection failed")
    print(type(e).__name__, ":", e)