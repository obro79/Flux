# Which exchange moves first?

When a coin's price moves, which exchange moves first, by how long, and could anybody use it after costs?

**No result on real data is published yet.** Everything below was measured on made-up quotes with a known answer.

```sh
make research                                                          # made-up quotes, truth beside estimate
uv run --group research python -m research.study quotes.parquet        # recorded quotes
uv run --group research python -m research.fake --seeds 200            # how often is it right? About X minutes
```

Both studies write `leadlag.csv` and `leadlag.html` to `research/out`.
