#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""와이코프 관제탑 PWA 아이콘 생성기 (Pillow).
실행: python3 tools/make_icons.py
결과: icon-192.png, icon-512.png, icon-512-maskable.png, apple-touch-icon.png (패키지 루트)
"""
import os
import math
from PIL import Image, ImageDraw

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SS = 3  # 슈퍼샘플링 배율

C_BG_EDGE = (10, 11, 14)      # #0A0B0E
C_BG_GLOW = (34, 38, 48)      # 상단 중앙 은은한 글로우
C_UP = (248, 113, 113)        # 앱 다크테마 상승(#f87171)
C_DOWN = (96, 165, 250)       # 앱 다크테마 하락(#60a5fa)
C_AMBER = (251, 191, 36)      # 추세선/강조(#fbbf24)


def lerp(a, b, t):
    return tuple(int(round(a[i] + (b[i] - a[i]) * t)) for i in range(3))


def catmull_rom(points, samples=24):
    """Catmull-Rom 스플라인을 따라 촘촘한 점 목록 반환."""
    pts = [points[0]] + list(points) + [points[-1]]
    out = []
    for i in range(1, len(pts) - 2):
        p0, p1, p2, p3 = pts[i - 1], pts[i], pts[i + 1], pts[i + 2]
        for s in range(samples):
            t = s / samples
            t2, t3 = t * t, t * t * t
            x = 0.5 * ((2 * p1[0]) + (-p0[0] + p2[0]) * t +
                       (2 * p0[0] - 5 * p1[0] + 4 * p2[0] - p3[0]) * t2 +
                       (-p0[0] + 3 * p1[0] - 3 * p2[0] + p3[0]) * t3)
            y = 0.5 * ((2 * p1[1]) + (-p0[1] + p2[1]) * t +
                       (2 * p0[1] - 5 * p1[1] + 4 * p2[1] - p3[1]) * t2 +
                       (-p0[1] + 3 * p1[1] - 3 * p2[1] + p3[1]) * t3)
            out.append((x, y))
    out.append(points[-1])
    return out


def draw_icon(size, maskable=False, rounded=True, content_scale=0.90):
    S = size * SS
    k = S / 1024.0

    # 1) 배경: 어두운 세로 그라데이션 + 중앙 상단 은은한 글로우
    small = Image.new("RGB", (64, 64))
    sp = small.load()
    for y in range(64):
        for x in range(64):
            dx = (x - 31.5) / 64.0
            dy = (y - 22.0) / 64.0
            d = math.sqrt(dx * dx + dy * dy)
            glow = max(0.0, 1.0 - d / 0.80) ** 1.6
            sp[x, y] = lerp(C_BG_EDGE, C_BG_GLOW, glow)
    img = small.resize((S, S), Image.BICUBIC).convert("RGB")
    draw = ImageDraw.Draw(img, "RGBA")

    # 2) 아주 옅은 격자 (차트 느낌)
    step = S / 8.0
    for i in range(1, 8):
        p = int(i * step)
        draw.line([(p, 0), (p, S)], fill=(255, 255, 255, 7), width=max(1, int(2 * k)))
        draw.line([(0, p), (S, p)], fill=(255, 255, 255, 7), width=max(1, int(2 * k)))

    # 3) 콘텐츠 좌표 변환 (1024 기준 디자인 → 가운데 정렬 + 축소)
    cx, cy = 512.0, 512.0

    def T(x, y):
        return (cx + (x - cx) * content_scale) * k, (cy + (y - cy) * content_scale) * k

    # 4) 앰버 추세선 (캔들 뒤에 깔리는 곡선)
    curve = catmull_rom([
        (205, 742), (330, 676), (455, 648), (575, 566), (690, 442), (820, 262)
    ])
    cpts = [T(x, y) for x, y in curve]
    lw = int(20 * k * content_scale)
    draw.line(cpts, fill=C_AMBER + (235,), width=lw, joint="curve")
    for pt in (cpts[0], cpts[-1]):
        r = lw / 2.0
        draw.ellipse([pt[0] - r, pt[1] - r, pt[0] + r, pt[1] + r], fill=C_AMBER + (235,))

    # 5) 캔들 4개 (축적 → 상승 마크업: 파랑(하락) · 빨강(상승) · 파랑(눌림) · 빨강(돌파))
    #    (x, wick_top, body_top, body_bottom, wick_bottom, color)
    candles = [
        (298, 512, 572, 716, 764, C_DOWN),
        (432, 404, 452, 586, 640, C_UP),
        (566, 420, 478, 560, 612, C_DOWN),
        (702, 238, 296, 468, 524, C_UP),
    ]
    cw = 78
    for (x, wt, bt, bb, wb, col) in candles:
        # 심지
        x0, y0 = T(x, wt)
        x1, y1 = T(x, wb)
        ww = max(2, int(16 * k * content_scale))
        draw.line([(x0, y0), (x1, y1)], fill=col, width=ww)
        r = ww / 2.0
        draw.ellipse([x0 - r, y0 - r, x0 + r, y0 + r], fill=col)
        draw.ellipse([x1 - r, y1 - r, x1 + r, y1 + r], fill=col)
        # 몸통 (둥근 사각형)
        bx0, by0 = T(x - cw / 2.0, bt)
        bx1, by1 = T(x + cw / 2.0, bb)
        rad = int(18 * k * content_scale)
        draw.rounded_rectangle([bx0, by0, bx1, by1], radius=rad, fill=col)

    # 6) 외곽 둥글리기(any 용) 또는 풀블리드(maskable / apple)
    if rounded:
        radius = int(S * 0.225)
        mask = Image.new("L", (S, S), 0)
        ImageDraw.Draw(mask).rounded_rectangle([0, 0, S - 1, S - 1], radius=radius, fill=255)
        out = Image.new("RGBA", (S, S), (0, 0, 0, 0))
        out.paste(img, (0, 0), mask)
    else:
        out = img.convert("RGBA")

    return out.resize((size, size), Image.LANCZOS)


def main():
    specs = [
        ("icon-192.png", 192, False, True, 0.90),
        ("icon-512.png", 512, False, True, 0.90),
        ("icon-512-maskable.png", 512, True, False, 0.80),   # 마스커블 안전영역(원 안 80%) 안에 들어오게 축소
        ("apple-touch-icon.png", 180, False, False, 0.86),   # iOS가 모서리를 알아서 둥글게 처리
    ]
    for name, size, maskable, rounded, cs in specs:
        im = draw_icon(size, maskable=maskable, rounded=rounded, content_scale=cs)
        path = os.path.join(HERE, name)
        im.save(path, "PNG", optimize=True)
        print("saved %s  %dx%d  %.1f KB" % (path, im.width, im.height, os.path.getsize(path) / 1024.0))


if __name__ == "__main__":
    main()
