# MovieLens 32M

The course profile reads the extracted GroupLens release in `ml-32m/`. Those files stay out of Git. `links.csv` is present for checksum verification and is not loaded.

The fixed release used here is MovieLens 32M, generated 13 October 2023: 32,000,204 ratings, 2,000,072 tag applications, 87,585 movies, and 200,948 users. Ratings run from 0.5 to 5.0 in half-star steps.

Cite the dataset in the report as Harper and Konstan, "The MovieLens Datasets: History and Context," ACM Transactions on Interactive Intelligent Systems 5, 4 (2015), https://doi.org/10.1145/2827872. The release itself is the GroupLens MovieLens 32M dataset.

The license allows research use with acknowledgment. It does not allow a claim of University of Minnesota or GroupLens endorsement, and commercial or revenue-bearing use needs prior permission from GroupLens. The loader checks the published MD5 checksums before a course load:

| MD5 | File |
| --- | --- |
| 8f033867bcb4e6be8792b21468b4fa6e | links.csv |
| 0df90835c19151f9d819d0822e190797 | movies.csv |
| cf12b74f9ad4b94a011f079e26d4270a | ratings.csv |
| 963bf4fa4de6b8901868fddd3eb54567 | tags.csv |

The course cohort is the first 16,000 distinct valid user ids from `ratings.csv`, ordered by SHA-256 of `movie-night-v1:` plus the decimal user id, with numeric id as the tie-break. `sampleRank` is that position starting at 1. All movies are loaded. Rating and tag event histories stay in the CSV files; MongoDB keeps only the catalogue, the cohort, and watchlist rows.

`topTags` counts source tag applications after Unicode normalization, whitespace collapsing, and casefolding. It keeps five tags per movie. Ties break by the normalized tag text. That count is not the distinct-tagger count planned for analytical question A6.

The smoke profile uses `tests/fixtures/smoke/` and the separate database `movie_night_smoke`. The fixture includes a quoted UTF-8 title, a missing year, a year range, a trailing space before the year is parsed, a repeated genre, `(no genres listed)`, duplicate ratings, an invalid rating, an unmatched movie id, tag case and whitespace variants, and extra unseen titles for a later recommendation check.
