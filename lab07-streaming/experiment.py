import csv
from time import perf_counter

from inference import ask
from lake import batch


def run():
    longest = sorted(batch(), key=lambda r: -len(r["description"]))[:20]
    ask(longest[0], "whole")
    times = [0.0, 0.0]
    changes = 0
    with open("results/long.csv", "w", newline="", encoding="utf8") as file:
        out = csv.writer(file)
        out.writerow(["vacancy_id", "chars", "truncated", "whole", "chunks", "parts", "whole_s", "chunks_s"])
        for row in longest:
            start = perf_counter()
            a = ask(row, "whole")
            mid = perf_counter()
            b = ask(row, "chunks")
            end = perf_counter()
            times[0] += mid - start
            times[1] += end - mid
            changes += a["work_format"] != b["work_format"]
            values = [row["vacancy_id"], len(row["description"]), a["truncated"], a["work_format"],
                      b["work_format"], b["chunks"], round(mid-start, 3), round(end-mid, 3)]
            out.writerow(values)
            file.flush()
            print(*values, flush=True)
    print(f"changed={changes}/20 whole={times[0]:.3f}s chunks={times[1]:.3f}s ratio={times[1]/times[0]:.2f}")


if __name__ == "__main__":
    run()
