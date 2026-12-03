/** @type {import('tailwindcss').Config} */
export default {
  darkMode: 'class',
  content: [
    "./frontend/index.html",
    "./frontend/src/**/*.{js,ts,jsx,tsx}",
  ],
  theme: {
    extend: {
      // Databricks brand palette only (brandguides.brandfolder.com/databricks-extended-brand-guidelines/colors).
      // Tailwind's own colour scales are remapped onto it so existing utility classes
      // (text-gray-500, bg-blue-100, …) stay on-brand. The guide gives shades 300–800,
      // so lighter steps (50–200) reuse 300 and darker ones (900) reuse 800; neutrals
      // run Oat → brand grays → Navy.
      colors: (() => {
        const scale = (s300, s400, s500, s600, s700, s800, lighter = s300) => ({
          50: lighter, 100: lighter, 200: s300, 300: s300, 400: s400,
          500: s500, 600: s600, 700: s700, 800: s800, 900: s800, 950: s800,
        })
        const lava = scale('#FABFBA', '#FF9E94', '#FF5F46', '#FF3621', '#BD2B26', '#801C17')
        // Text shades skew darker so warning / success text stays legible on white.
        const yellow = scale('#FFDB96', '#FFCC66', '#FFAB00', '#BA7B23', '#7D5319', '#7D5319')
        const green = scale('#9ED6C4', '#42BA91', '#00A972', '#00875C', '#095A35', '#095A35')
        const blue = scale('#BAE1FC', '#4299E0', '#2272B4', '#2272B4', '#0E538B', '#04355D')
        const maroon = scale('#D69EA8', '#BF7080', '#AB4057', '#98102A', '#730D21', '#4A121A')
        const neutral = {
          50: '#F9F7F4', 100: '#EEEDE9', 200: '#DCE0E2', 300: '#C4CCD6', 400: '#90A5B1',
          500: '#5A6F77', 600: '#5A6F77', 700: '#303F47', 800: '#1B3139', 900: '#0B2026', 950: '#0B2026',
        }
        return {
          black: '#0B2026', // Navy 900 — overlays (bg-black/40)
          gray: neutral, slate: neutral, zinc: neutral, neutral, stone: neutral,
          red: lava, rose: lava, orange: lava,
          amber: yellow, yellow, lime: green,
          green, emerald: green, teal: green,
          blue, sky: blue, cyan: blue, indigo: blue,
          purple: maroon, violet: maroon, fuchsia: maroon, pink: maroon,
          db: {
            red: '#FF3621',          // Lava 600 — primary
            'red-dark': '#BD2B26',   // Lava 700
            'red-light': '#FF5F46',  // Lava 500
            orange: '#FF5F46',       // Lava 500
            navy: '#1B3139',         // Navy 800 — primary
            'navy-light': '#143D4A', // Navy 700
            'navy-900': '#0B2026',   // Navy 900
            'oat-medium': '#EEEDE9', // Oat Medium — primary
            'oat-light': '#F9F7F4',  // Oat Light — primary
            green: '#00A972',        // Green 600
            yellow: '#FFAB00',       // Yellow 600
            teal: '#2272B4',         // Blue 600
            purple: '#AB4057',       // Maroon 500
            charcoal: '#303F47',     // Gray – Navigation
            slate: '#303F47',        // Gray – Navigation
            'gray-900': '#0B2026',   // Navy 900
            'gray-800': '#1B3139',   // Navy 800
            'gray-600': '#5A6F77',   // Gray – Text
            'gray-100': '#EEEDE9',   // Oat Medium
            'gray-50': '#F9F7F4',    // Oat Light
            white: '#FFFFFF',
          },
        }
      })(),
      fontFamily: {
        sans: ['"DM Sans"', 'Inter', 'system-ui', '-apple-system', 'sans-serif'],
      },
    },
  },
  plugins: [],
}
