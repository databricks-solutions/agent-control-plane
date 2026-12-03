/**
 * Databricks brand colours — the only colours the app uses.
 * Source: https://brandguides.brandfolder.com/databricks-extended-brand-guidelines/colors
 * Primary first (Lava 600, Navy 800, Oat, White); the extended palette only where a
 * chart needs more distinct series. tailwind.config.js maps Tailwind's colour scales
 * onto the same values, so utility classes stay on-palette too.
 */

/** The full palette, by its guide name. */
export const BRAND = {
  // Primary
  lava600: '#FF3621',
  navy800: '#1B3139',
  oatMedium: '#EEEDE9',
  oatLight: '#F9F7F4',
  white: '#FFFFFF',
  // Extended — grays
  grayNavigation: '#303F47',
  grayText: '#5A6F77',
  grayLines: '#DCE0E2',
  // Extended — maroon
  maroon800: '#4A121A', maroon700: '#730D21', maroon600: '#98102A',
  maroon500: '#AB4057', maroon400: '#BF7080', maroon300: '#D69EA8',
  // Extended — lava
  lava800: '#801C17', lava700: '#BD2B26', lava500: '#FF5F46', lava400: '#FF9E94', lava300: '#FABFBA',
  // Extended — yellow
  yellow800: '#7D5319', yellow700: '#BA7B23', yellow600: '#FFAB00',
  yellow500: '#FCBA33', yellow400: '#FFCC66', yellow300: '#FFDB96',
  // Extended — green
  green800: '#095A35', green700: '#00875C', green600: '#00A972',
  green500: '#42BA91', green400: '#70C4AB', green300: '#9ED6C4',
  // Extended — blue
  blue800: '#04355D', blue700: '#0E538B', blue600: '#2272B4',
  blue500: '#4299E0', blue400: '#8ACAFF', blue300: '#BAE1FC',
  // Extended — navy
  navy900: '#0B2026', navy700: '#143D4A', navy600: '#1B5162',
  navy500: '#618794', navy400: '#90A5B1', navy300: '#C4CCD6',
} as const

// Primary brand colour
export const DB_RED = BRAND.lava600

/** Categorical series palette: primary colours first, then extended hues that stay
 *  distinguishable from each other. */
export const DB_COLORS = [
  BRAND.lava600,
  BRAND.navy800,
  BRAND.blue600,
  BRAND.green600,
  BRAND.yellow600,
  BRAND.maroon500,
  BRAND.navy500,
  BRAND.lava400,
  BRAND.blue400,
  BRAND.green400,
  BRAND.yellow400,
  BRAND.maroon300,
] as const

// Semantic mapping for charts
export const DB_CHART = {
  primary: BRAND.lava600,
  secondary: BRAND.navy800,
  success: BRAND.green600,
  warning: BRAND.yellow600,
  error: BRAND.lava700,
  info: BRAND.blue600,
  accent: BRAND.lava500,
  muted: BRAND.navy500,
} as const

// Grid / axis / tooltip text
export const DB_GRID = BRAND.grayLines
export const DB_AXIS_TEXT = BRAND.grayText
export const DB_TOOLTIP_TEXT = BRAND.navy800

// Gradient helpers (for area/bar fills)
export const DB_RED_LIGHT = BRAND.lava500
export const DB_RED_BG = 'rgba(255, 54, 33, 0.08)' // Lava 600 at 8%

// Lava shades for heatmap / bar visualisations (p25→max)
export const DB_RED_SHADES = {
  p25: BRAND.lava600,
  p50: BRAND.lava500,
  p75: BRAND.lava400,
  max: BRAND.lava300,
} as const
