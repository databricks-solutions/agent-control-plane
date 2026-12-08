# Screenshots

Images used by the root `README.md`:

| File | Page |
|---|---|
| `hero.png` | Layered composite shown at the top of the README (generated) |
| `overview-cost.png` | Overview › Cost Overview |
| `overview-by-gateway-service.png` | Overview › By Gateway Service |
| `unity-gateway-usage.png` | Unity Gateway › Usage |

## Refreshing them

1. Take full-window screenshots of the pages (any size; around 2000 px wide is plenty).
2. Save them here under the same names, replacing the old ones.
3. Rebuild the hero (needs Pillow):

   ```bash
   python docs/screenshots/make_hero.py
   ```

   It stacks the images back to front (`unity-gateway-usage`, `overview-by-gateway-service`,
   `overview-cost`) with rounded corners and soft shadows on a transparent canvas, so it
   works on GitHub's light and dark themes. Pass other files to change the layers:
   `python docs/screenshots/make_hero.py back.png middle.png front.png -o docs/screenshots/hero.png`.

To add a page to the "More screenshots" gallery, add its PNG here and a line in the
`<details>` block near the top of the root `README.md`.
