import argparse
from pathlib import Path
import pandas as pd


def export_one(source: Path, target: Path):
    if source.exists():
        frame = pd.read_parquet(source)
        frame.to_csv(target, index=False, encoding='utf-8-sig')
        print(f'Exported {target.name}: {len(frame):,} rows')
    else:
        print(f'Skipped missing source: {source}')


def main():
    p = argparse.ArgumentParser(description='Export curated Parquet datasets for Power BI.')
    p.add_argument('--input', required=True, help='Curated output root')
    p.add_argument('--outdir', required=True, help='Dashboard output directory')
    args = p.parse_args()
    root, out = Path(args.input), Path(args.outdir)
    out.mkdir(parents=True, exist_ok=True)
    export_one(root / 'curated_customers', out / 'curated_customers.csv')
    export_one(root / 'curated_subscriptions', out / 'curated_subscriptions.csv')
    export_one(root / 'curated_merchants', out / 'curated_merchants.csv')


if __name__ == '__main__':
    main()
