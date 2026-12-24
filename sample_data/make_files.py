"""Make the Excel files of the example: two exports of the statistics of LinkedIn posts. All data is fictional.

    python sample_data/make_files.py --target /tmp/linkedin

One file is one post on the day of the export: a form with the metrics, the links of the post and its audience, one
under another. The metrics are totals since the post was published, so a later export of the same post has the same
file name and larger numbers. The files are laid out as dbx_framework/loads/excel_to_table.py expects them:
<target>/export_date=YYYY-MM-DD/<file>.xlsx. Copy the folders of the target to the landing path of the source.
Needs openpyxl (requirements-dev.txt).
"""
import argparse
from pathlib import Path

import openpyxl


AUTHOR = "demo-author"
# post: activity id (in the file name), URL (holds the id of the post), date and time of publishing.
POSTS = {
    "sale": ("1000000000000000101", f"https://www.example.com/posts/{AUTHOR}_winter-sale-share-1000000000000000001-demo",
             "01/05/2026", "9:15 AM"),
    "hiring": ("1000000000000000102", f"https://www.example.com/posts/{AUTHOR}_we-are-hiring-share-1000000000000000002-demo",
               "01/05/2026", "4:40 PM"),
    "video": ("1000000000000000103", f"https://www.example.com/posts/{AUTHOR}_shop-tour-ugcPost-1000000000000000003-demo",
              "01/06/2026", "12:05 PM"),
}
METRICS = (
    "Impressions", "Members reached", "Profile viewers from this post", "Followers gained from this post",
    "Social engagements", "Reactions", "Comments", "Reposts", "Saves", "Sends on LinkedIn",
    "Link engagements", "Premium custom button engagements",
)
# export date: {post: (metrics in the order of METRICS, {link: engagements}, [(category, value, percent)])}.
EXPORTS = {
    "2026-01-06": {
        "sale": ((1250, 980, 14, 3, 57, 41, 8, 4, 3, 1, 22, 0),
                 {"https://www.example.com/shop": 19, "https://www.example.com/terms": 3},
                 [("Location", "Atlantis", "46%"), ("Location", "Eldorado", "12%"), ("Industry", "Retail", "31%"),
                  ("Seniority", "Senior", "28%"), ("Seniority", "Owner", "<1%")]),
        "hiring": ((640, 512, 9, 1, 25, 18, 5, 1, 0, 1, 0, 0),
                   {},
                   [("Location", "Atlantis", "52%"), ("Industry", "Logistics", "17%")]),
    },
    "2026-01-07": {
        "sale": ((2115, 1604, 21, 5, 88, 63, 12, 6, 5, 2, 37, 1),
                 {"https://www.example.com/shop": 32, "https://www.example.com/terms": 5},
                 [("Location", "Atlantis", "44%"), ("Location", "Eldorado", "15%"), ("Industry", "Retail", "29%"),
                  ("Seniority", "Senior", "30%")]),
        "video": ((3480, 2790, 33, 8, 142, 109, 17, 9, 4, 3, 0, 0),
                  {},
                  [("Location", "Eldorado", "38%"), ("Industry", "Retail", "24%"), ("Seniority", "Owner", "<1%")]),
    },
}


def sheet_rows(post, metrics, links, audience):
    """The rows of the sheet; every value is text, the numbers have commas."""
    _, url, day, time = POSTS[post]
    return [
        ("Post URL", url), ("Post Date", day), ("Post Publish Time", time),
        *[(name, f"{value:,}") for name, value in zip(METRICS, metrics, strict=True)],
        (),
        *[(link, f"{engagements:,}") for link, engagements in links.items()],
        (),
        ("Category", "Value", "%"),
        *audience,
    ]


def make_files(target):
    """Write the files, replacing the ones of an earlier run, and return their paths."""
    paths = []
    for day, posts in EXPORTS.items():
        folder = Path(target) / f"export_date={day}"
        folder.mkdir(parents=True, exist_ok=True)
        for post, content in posts.items():
            workbook = openpyxl.Workbook()
            for row in sheet_rows(post, *content):
                workbook.active.append(row)
            paths.append(folder / f"SinglePostAnalytics_{AUTHOR}_{POSTS[post][0]}.xlsx")
            workbook.save(paths[-1])
    return paths


def main(argv=None):
    parser = argparse.ArgumentParser(description="Make the Excel files of the example.")
    parser.add_argument("--target", required=True, help="folder for the files, made when it does not exist")
    for path in make_files(parser.parse_args(argv).target):
        print(path)


if __name__ == "__main__":
    main()
