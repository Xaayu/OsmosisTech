# A tiny project to ship to a worker:
#   symbion run --files examples/hello-project --out results -- python main.py
# (use python3 on Linux/macOS if `python` is not available)
import os, platform

n = int(open("data.txt").read())
os.makedirs("results", exist_ok=True)
with open("results/answer.txt", "w") as f:
    f.write(f"{n} doubled is {n * 2}\n")
    f.write(f"computed on {platform.node()}\n")

print("job", os.environ.get("SYMBION_JOB_ID"), "ran on", os.environ.get("SYMBION_NODE_ID"))
print("files in the job folder:", sorted(os.listdir(".")))
