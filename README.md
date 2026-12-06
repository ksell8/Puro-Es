# Puro Español

This project was made because I am fucking annoyed with streaming providers not allowing me to filter on audio languages available.

I'm trying to learn Spanish.  All my devices are in Spanish.  And the streaming providers put the titles in Spanish when there is no Spanish audio or Spanish captions available.  It drives me goddamn bonkers.  What's the fucking point in putting a title in Spanish when the MOVIE IS NOT IN SPANISH.

I digress.  This was made with **Claude**. The plan is to clean it up so it can be updated automatically once per week.  The basis for Claude's work is in .claude.  I additionally yelled at it to make performance tweaks and pull from the jsons instead of re-gathering data we already had.  Time to complete initial prototype: 3 hrs.  I have no clue how it made shit pretty, that's not my job.

### Decisions that need to be made for this shit to scale

1) Are we going to regenerate the data each time or cache it?
2) If the former, each streaming service should be broken up so they can maybe run in lambdas (space/time limitations will be difficult there).
3) If the latter, a database is probably necessary rather than loading everything in memory, and we will also need to figure out how to remove stale data (shit that is no longer streaming).

### Cool Improvements

1) Allowing non-English original dubs.  Right now I went with English for a limited scope.  I'm limited to 1000 calls/month with WatchMode.
2) Figure out how to view the full description.
3) Make language of choice configurable.

### How to see the site

The generated data isn't kept in the repository. Download the live copy first:

    curl -o data/titles.json https://trippyhippies.org/puro-es/data/titles.json
    curl -o data/meta.json https://trippyhippies.org/puro-es/data/meta.json

(or generate it with `uv run scripts/update.py`, see below).

Then locally run: python3 -m http.server 9000

and then go to http://localhost:9000 (lol)

Or go to: https://trippyhippies.org/puro-es

### Automatic updates and deployment

`.github/workflows/deploy.yml` regenerates the data and deploys the site to https://trippyhippies.org/puro-es/ every Monday (09:17 UTC), on every push to `main`, and on demand (Actions > Update data and deploy > Run workflow). It starts from the published `data/titles.json` and `data/meta.json`, pulled from the S3 bucket (pull requests read them from the public site instead), runs `uv run scripts/update.py`, checks the result with `scripts/check_data.py` (it refuses to publish if more than half the titles disappear), and uploads `index.html`, `assets/` and `data/titles.json` + `data/meta.json` with [s3deploy](https://github.com/bep/s3deploy). Pull requests never deploy; by default they skip the generation (it takes about half an hour) and only check the published data. Add the `regenerate` label to a pull request to run the full generation on it. `check_data.py` prints the published and the new `meta.json` side by side. The deploy only touches the `puro-es/` prefix of the bucket and deletes files there that are no longer in the build: in its log, `skipping` means unchanged, `↑` means uploaded, and `not found in source, deleting` means a key under `puro-es/` that isn't part of the build (such as files uploaded by hand, or the empty `puro-es/` folder objects the S3 console creates) is removed; all of them are then invalidated in CloudFront. update.py strips stray whitespace and surrounding quotes from the API keys, so the secrets can be pasted as-is.

It needs the repository secrets `WATCHMODE_API_KEY` and `TMDB_BEARER_TOKEN`, and the same repository variables as the other trippyhippies.org sites: `AWS_ROLE_ARN`, `AWS_REGION`, `S3_BUCKET`, `CLOUDFRONT_DISTRIBUTION_ID`. GitHub pauses scheduled workflows after 60 days without repository activity; re-enable it from the Actions tab if that happens.

### How to reuse the scripts for your lang of choice

Edit the `es` to be what the fuck you want.  Start without my `data/titles.json` (don't download it).  You'll also need to update fetch_latin_spanish_translation() to be your own function.

Then:

    uv sync
    uv run scripts/update.py

## APIs Used

Big thanks to the two API providers who made this shit fly.  Without them, I would've had to scrape the big boys.

[WatchMode API](https://api.watchmode.com/docs)

[TMDB API](https://developer.themoviedb.org/reference/getting-started)
