import json
import sys
from cdr_generator import make_cdr

N = int(sys.argv[1]) if len(sys.argv) > 1 else 5_000_000
with open("cdr_history.json", "w") as f:
    for i in range(N):
        f.write(json.dumps(make_cdr()) + "\n")
        if i % 500_000 == 0:
            print(i)
print("Fichier généré")