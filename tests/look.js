// Run inside the page by test_browser.py. Reports what a visitor can see.
(() => {
  const main = document.querySelector('[data-testid=stMain]');
  const color = text => { const n = text.match(/[\d.]+/g).map(Number); return n.length < 4 ? [...n, 1] : n; };
  const over = (top, below) => [0, 1, 2].map(i => top[i] * top[3] + below[i] * (1 - top[3]));
  const light = c => { const v = c.map(n => (n /= 255) <= .03928 ? n / 12.92 : ((n + .055) / 1.055) ** 2.4);
    return .2126 * v[0] + .7152 * v[1] + .0722 * v[2]; };
  const seen = e => e.checkVisibility({opacityProperty: true, visibilityProperty: true}) &&
    e.getBoundingClientRect().width > 1;
  const elements = [...document.querySelectorAll('.stApp, .stApp *')].filter(seen);
  const backgrounds = {}, faint = {};
  for (const e of elements) {
    const c = color(getComputedStyle(e).backgroundColor);
    if (c[3] > 0) backgrounds[c.slice(0, 3)] = e.className.toString().slice(0, 60) || e.tagName;
  }
  const words = document.createTreeWalker(document.querySelector('.stApp'), NodeFilter.SHOW_TEXT);
  while (words.nextNode()) {
    const e = words.currentNode.parentElement, text = words.currentNode.textContent.trim();
    if (!text || !seen(e) || e.closest('svg, style, [data-testid=stSlider]')) continue;
    let below = [255, 255, 255];
    const layers = [];
    for (let x = e; x; x = x.parentElement) layers.unshift(color(getComputedStyle(x).backgroundColor));
    for (const layer of layers) below = over(layer, below);
    const ink = light(over(color(getComputedStyle(e).color), below)), paper = light(below);
    const contrast = (Math.max(ink, paper) + .05) / (Math.min(ink, paper) + .05);
    if (contrast < 4.5) faint[text.slice(0, 40)] = +contrast.toFixed(1);
  }
  const box = e => e.getBoundingClientRect();
  return {
    links: [...document.querySelectorAll('.st-key-nav a')].filter(a => {
      const r = box(a), hit = document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2);
      return seen(a) && r.left >= 0 && r.right <= innerWidth && a.contains(hit);
    }).map(a => a.innerText.trim()),
    here: [...document.querySelectorAll('.st-key-here a')].map(a => a.innerText.trim()),
    menu: !!document.querySelector('[data-testid=stMainMenu] button'),
    sideways: main.scrollWidth - main.clientWidth,
    errors: document.querySelectorAll('[data-testid=stException], [data-testid=stAlert]').length,
    font: document.fonts.check('700 16px "IBM Plex Sans"'),
    backgrounds, faint,
    drawings: [...document.querySelectorAll('.stApp [role=img]')].filter(e => seen(e) &&
      [...e.querySelectorAll('rect')].some(r => box(r).width > 1 && box(r).height > 1)).length,
    pictures: [...document.querySelectorAll('svg[viewBox][role=img]')].filter(seen).map(s => ({
      kind: s.getAttribute('class'), label: s.getAttribute('aria-label'), height: box(s).height,
      cut: [...s.querySelectorAll('text')].filter(t => box(t).right > box(s).right + 1 ||
        box(t).left < box(s).left - 1).map(t => t.textContent),
      text: Math.min(...[...s.querySelectorAll('text')].map(t =>
        t.getAttribute('font-size') * box(s).width / s.viewBox.baseVal.width))})),
    numbers: [...document.querySelectorAll('.num')].filter(e => getComputedStyle(e).textAlign !== 'right').length,
    unaligned: [...document.querySelectorAll('.scroll table')].flatMap(t => [...t.rows].slice(1).flatMap(r =>
      [...r.cells].filter(c => /^[+\u2212]?[\d,.]+( [A-Z]{3})?$/.test(c.innerText.trim()) &&
        c.innerText.trim().length < 19 && !c.classList.contains('num')).map(c => c.innerText))),
    cut: [...document.querySelectorAll('.scroll')].filter(e => seen(e) &&
      (e.scrollWidth > e.clientWidth + 1 || e.scrollHeight > e.clientHeight + 1)).map(e => e.ariaLabel),
    height: main.scrollHeight,
  };
})()
