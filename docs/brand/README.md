# Brand

The look of self-hosted Scraperack. It is the Scraperack Cloud brand in green instead of cyan, so the two are easy to
tell apart. Change it only when the owner asks.

## Name

**Scraperack**. One word, capital S. The hosted service is **Scraperack Cloud**.

## Logo

![The logo](logo-512.png)

An S drawn as one white line that is also a server rack: three bars, each a rack unit, joined by two bends. Small
cuts in the bends split it into the three units. The status lights and the vents make the units look like hardware.
The shape is the same as Scraperack Cloud's; only the colors differ.

| File | Use |
|---|---|
| [logo.svg](logo.svg) | The source, with rounded corners. Everything else is made from it. |
| [logo-512.png](logo-512.png) | Where SVG does not work: docs, chats, slides. |
| [logo-square.svg](logo-square.svg) | Without rounded corners, for places that round or crop it themselves. |
| [logo-square-512.png](logo-square-512.png), [logo-square-120.png](logo-square-120.png) | The same as PNG. |

The GUI uses copies in `platform/gui/brand/`: `logo.svg` (favicon and menu) and `apple-touch-icon.png` (180 × 180,
square). Change `logo.svg` here first, then copy and export again:

```sh
rsvg-convert -w 512 -h 512 logo.svg -o logo-512.png
rsvg-convert -w 512 -h 512 logo-square.svg -o logo-square-512.png
rsvg-convert -w 120 -h 120 logo-square.svg -o logo-square-120.png
rsvg-convert -w 180 -h 180 logo-square.svg -o ../../platform/gui/brand/apple-touch-icon.png
```

### Geometry

On a 512 × 512 canvas:

- The line is 76 thick everywhere, and both bends have a radius of 58.
- Turned by 180° around the center, the S is the same S. Keep it that way.
- The rounded ends of the top and bottom bars reach exactly as far as the bends: x 100 to 412.
- The cuts in the bends are 12 thick and horizontal, through the middle of each bend.

### Do not

- Add gradients, shadows or outlines.
- Recolor the S or put it on another color than the brand color.
- Stretch, rotate or redraw it.

## Colors

Flat colors only.

| Name | Hex | Use |
|---|---|---|
| Brand | `#059669` | The logo's background, and the accent of the GUI: main buttons, the active menu item, progress. |
| Brand dark | `#047857` | The status lights and vents in the logo. |
| Brand light | `#34d399` | Text and links in the brand color on the dark background, where `#059669` is too dark to read. |
| White | `#ffffff` | The S. |

The GUI's own colors are dark grays (`platform/gui/style.css`), with the brand color as the only accent.

The GUI serves the brand colors at `/brand.css`, on its own origin and without an API key:

```css
:root { --accent: #059669; --accent-dark: #047857; --accent-light: #34d399; }
```

Plugin pages link it (`<link rel="stylesheet" href="/brand.css">`) and use these variables instead of colors of their
own, so every page has the same accent.
