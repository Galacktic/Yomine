// Dictionary HTML from Yomitan, made safe to insert with {@html}.

/** Anki-media refs can never resolve here (and every DOM insert re-requests
 * them, spamming 404s), so only safe `data:image/*` URIs survive CSS `url()`. */
function scrubCssUrls(css: string): string {
	return css
		.replace(/</g, '')
		.replace(/@import[^;]*(;|$)/gi, '')
		.replace(/expression\s*\(/gi, 'blocked(')
		.replace(/url\(\s*(?!['"]?data:image\/(?:png|jpeg|jpg|gif|webp|avif);)[^)]*\)/gi, 'none');
}

function isSafeImageSrc(value: string): boolean {
	const normalized = value.replace(/[\x00-\x20]+/g, '');
	return /^(https?:|data:image\/(?:png|jpeg|jpg|gif|webp|avif);)/i.test(normalized);
}

function hasDangerousScheme(value: string): boolean {
	const normalized = value.replace(/[\x00-\x20]+/g, '');
	return /^(?:javascript|vbscript|data):/i.test(normalized);
}

const DANGEROUS_ELEMENTS =
	'script, iframe, object, embed, link, meta, svg, math, base, form, template, noscript';

const URL_ATTRS = new Set(['src', 'href', 'xlink:href', 'action', 'formaction', 'data', 'poster']);

/** Defang third-party dictionary HTML. Embedded style tags are kept — Yomitan
 * scopes them under `.yomitan-glossary` — but purged of external loads and expressions. */
export function sanitize(html: string): string {
	const doc = new DOMParser().parseFromString(html, 'text/html');
	doc.querySelectorAll(DANGEROUS_ELEMENTS).forEach((el) => el.remove());
	doc.querySelectorAll('style').forEach((el) => {
		el.textContent = scrubCssUrls(el.textContent ?? '');
	});
	for (const el of doc.body.querySelectorAll('*')) {
		for (const attr of [...el.attributes]) {
			const name = attr.name.toLowerCase();
			if (name.startsWith('on') || name === 'srcdoc' || name === 'srcset') {
				el.removeAttribute(attr.name);
			} else if (URL_ATTRS.has(name) && hasDangerousScheme(attr.value)) {
				// Keep safe raster data: URIs on IMG (checked again below).
				if (!(el.tagName === 'IMG' && name === 'src' && isSafeImageSrc(attr.value))) {
					el.removeAttribute(attr.name);
				}
			} else if (name === 'style') {
				el.setAttribute(attr.name, scrubCssUrls(attr.value));
			}
		}
		if (el.tagName === 'A') el.removeAttribute('href');
		// An unresolvable image must take its Yomitan container along —
		// the styled wrapper alone renders as an empty white box.
		if (el.tagName === 'IMG' && !isSafeImageSrc(el.getAttribute('src') ?? '')) {
			(el.closest('a.gloss-image-link, span.gloss-image-container') ?? el).remove();
		}
	}
	return doc.body.innerHTML;
}
