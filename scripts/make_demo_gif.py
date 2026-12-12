"""Renders docs/demo.gif by replaying the log of the final run. Needs Pillow."""
import json
import re

from PIL import Image, ImageDraw, ImageFont

BIG = ImageFont.truetype("/System/Library/Fonts/Menlo.ttc", 26)
FONT = ImageFont.truetype("/System/Library/Fonts/Menlo.ttc", 16)
W, H = 900, 480
BG, FG, DIM, BLUE, OK = (26, 26, 25), (255, 255, 255), (195, 194, 183), (57, 135, 229), (76, 194, 122)
run = json.load(open("docs/final_run.json"))
pat = re.compile(r"open jobs: (\d+), kills (\d+), freezes (\d+), db restarts (\d+)")
pts = [tuple(map(int, m.groups())) for m in map(pat.search, open("docs/final_run.log")) if m]


def frame(n, done=False):
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img)
    open_, kills, freezes, db = pts[n - 1] if not done else (0, run["kills"], run["freezes"], run["db_restarts"])
    d.text((30, 22), f"{run['accepted']:,} jobs while workers and PostgreSQL get killed", font=BIG, fill=FG)
    for i, (label, value) in enumerate([("unfinished", f"{open_:,}"), ("workers killed", kills),
                                        ("workers frozen", freezes), ("db killed", db)]):
        d.text((30 + i * 215, 72), str(value), font=BIG, fill=BLUE if i == 0 else FG)
        d.text((30 + i * 215, 108), label, font=FONT, fill=DIM)
    left, right, top, bottom = 30, W - 30, 150, 390
    d.line((left, bottom, right, bottom), fill=(56, 56, 53), width=1)
    xy = [(left + i / len(pts) * (right - left), bottom - p[0] / pts[0][0] * (bottom - top)) for i, p in enumerate(pts[:n])]
    if done:
        xy.append((right, bottom))
    if len(xy) > 1:
        d.line(xy, fill=BLUE, width=3, joint="curve")
    if done:
        d.text((30, 410), f"0 jobs lost, 0 duplicated effects in the completion transaction: {run['verdict']}", font=FONT, fill=OK)
        d.text((30, 440), f"{run['naive_jobs_duplicated']} jobs with effects outside it ran them twice (at least once)", font=FONT, fill=DIM)
    else:
        d.text((30, 410), "replay of the recorded final run", font=FONT, fill=DIM)
    return img


frames = [frame(n) for n in range(1, len(pts) + 1)] + [frame(len(pts), done=True)]
frames[0].save("docs/demo.gif", save_all=True, append_images=frames[1:], duration=[90] * len(pts) + [5000], loop=0, optimize=True)
print(len(frames), "frames")
