"""Run a two-input invoice report using files next to this example."""

from decimal import Decimal
from pathlib import Path

from refflow import DAG, LocalRunner


def invoice_dag(folder: Path) -> DAG:
    dag = DAG("invoice_report")
    values: dict[str, Decimal] = {}

    def read_amount():
        values["amount"] = Decimal((folder / "amount.txt").read_text().strip())

    def read_rate():
        values["rate"] = Decimal((folder / "rate.txt").read_text().strip())

    def report():
        total = values["amount"] * values["rate"]
        print(f"Invoice total: {total:.2f} USD")

    amount = dag.python("read_amount", read_amount)
    rate = dag.python("read_rate", read_rate)
    summary = dag.python("report", report)
    dag.depends(summary, on=[amount, rate])
    return dag


if __name__ == "__main__":
    folder = Path(__file__).resolve().parent / "data"
    run = LocalRunner().run(invoice_dag(folder))
    print(f"Run {run.run_id}: {run.state}")
    for name, task in run.tasks.items():
        print(name, task.state, task.error or "")
    raise SystemExit(int(run.state == "failed"))
