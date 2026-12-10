"""Build dependency-free, public HTML pages from the app's exported legal revision."""
import argparse
from html import escape
import json
from pathlib import Path
import re
from string import Template
from urllib.parse import urlparse

from service.legal import LEGAL_VERSION, WEBSITE

PATHS = {'imprint': 'imprint', 'privacy': 'privacy', 'terms': 'terms'}


def href(value):
    if urlparse(value).scheme not in {'https', 'mailto'}:
        raise ValueError('Public links must use https or mailto')
    return escape(value, quote=True)


def header():
    return ('<header class="site-header shell"><a class="brand" href="/">'
            '<img src="/assets/favicon.svg" width="42" height="42" alt="">'
            '<span>Music 2 Dance 2<small>Finde den Tanz in deiner Musik</small></span></a>'
            '<nav class="site-nav" aria-label="Hauptnavigation">'
            '<a href="/#so-gehts">So geht’s</a><a href="/#entdecken">Entdecken</a>'
            '<a class="nav-download" href="/#download">Die App</a></nav></header>')


def footer(bundle):
    return ('<footer class="site-footer shell"><p class="copyright">© 2026 '
            + escape(bundle['operatorName']) + ' · Music 2 Dance 2</p>'
            '<nav class="footer-links" aria-label="Rechtliche Informationen">'
            '<a href="/imprint/">Impressum</a><a href="/privacy/">Datenschutz</a>'
            '<a href="/terms/">Nutzungsbedingungen</a>'
            '<a href="/account-deletion/">Konto löschen</a></nav></footer>')


def page(title, description, path, content, bundle, site_url):
    return ('<!doctype html><html lang="de"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            '<meta name="description" content="' + escape(description, quote=True) + '">'
            '<meta name="theme-color" content="#295d62">'
            '<link rel="canonical" href="' + href(site_url + path) + '">'
            '<link rel="icon" type="image/svg+xml" href="/assets/favicon.svg">'
            '<link rel="stylesheet" href="/assets/style.css">'
            '<title>' + escape(title) + ' · Music 2 Dance 2</title></head><body>'
            '<a class="skip-link" href="#inhalt">Zum Inhalt</a>' + header()
            + '<main id="inhalt" class="legal-main shell">' + content + '</main>'
            + footer(bundle) + '</body></html>\n')


def legal_page(document, bundle, site_url, archived=False):
    path = PATHS[document['id']]
    revision = bundle['version']
    title = document['title']
    intro = ('<div class="legal-top"><p class="eyebrow">Music 2 Dance 2 · Rechtliches</p>'
             '<h1>' + escape(title) + '</h1><div class="legal-meta"><span>Stand: '
             + escape(bundle['updatedAt']) + '</span><span>Version '
             + escape(revision) + '</span></div></div>')
    if archived:
        intro += '<p class="notice">Archivierte Fassung. <a href="/' + path + '/">Aktuelle Fassung öffnen</a>.</p>'
    toc, sections = [], []
    for index, section in enumerate(document['sections'], 1):
        anchor = f'abschnitt-{index}'
        toc.append(f'<li><a href="#{anchor}">{escape(section["heading"])}</a></li>')
        paragraphs = ''.join('<p>' + escape(paragraph).replace('\n', '<br>') + '</p>'
                             for paragraph in section['text'].split('\n\n'))
        links = ''.join('<a href="' + href(link['url']) + '">' + escape(link['label']) + '</a>'
                        for link in section['links'])
        sections.append('<section id="' + anchor + '"><h2>' + escape(section['heading'])
                        + '</h2>' + paragraphs + ('<div class="legal-links">' + links + '</div>' if links else '') + '</section>')
    archive_url = f'/legal/{revision}/{path}/'
    content = (intro + '<div class="legal-layout"><nav class="legal-toc" aria-label="Inhaltsverzeichnis">'
               '<p>In diesem Dokument</p><ol>' + ''.join(toc) + '</ol></nav><article class="legal-document">'
               + ''.join(sections) + '<p class="version-link"><a href="' + archive_url
               + '">Dauerhafter Link zu dieser Fassung</a> · Über die Druckfunktion deines Browsers '
               'kannst du den Text speichern.</p></article></div>')
    canonical = archive_url if archived else f'/{path}/'
    return page(title, title + ' für die App und Projektwebsite Music 2 Dance 2.', canonical, content, bundle, site_url)


def store_links(config):
    result = []
    for label, platform, key in (('Google Play', 'Android', 'playStoreUrl'), ('App Store', 'iOS', 'appStoreUrl')):
        content = f'<span><small>{platform}</small><strong>{label}</strong></span>'
        if config.get(key):
            result.append('<a class="store-link" href="' + href(config[key]) + '">' + content + '<span aria-hidden="true">↗</span></a>')
        else:
            result.append('<div class="store-link">' + content + '<span class="coming">Bald verfügbar</span></div>')
    return ''.join(result)


def outputs():
    config = json.loads((WEBSITE / 'site.json').read_text(encoding='utf-8'))
    site_url = config['url'].rstrip('/')
    href(site_url)
    bundles = {}
    for source in sorted((WEBSITE / 'legal').glob('*.json')):
        bundle = json.loads(source.read_text(encoding='utf-8'))
        version = bundle['version']
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}\.\d+', version) or source.stem != version:
            raise ValueError('Legal archive filenames must match their version')
        bundles[version] = bundle
    current = bundles[LEGAL_VERSION]
    result = {}
    for revision, bundle in bundles.items():
        for document in bundle['documents']:
            path = PATHS[document['id']]
            result[f'legal/{revision}/{path}/index.html'] = legal_page(document, bundle, site_url, archived=True).encode()
            if revision == LEGAL_VERSION:
                result[f'{path}/index.html'] = legal_page(document, bundle, site_url).encode()
    template = Template((WEBSITE / 'index.template.html').read_text(encoding='utf-8'))
    result['index.html'] = template.substitute(site_url=href(site_url), header=header(), footer=footer(current),
        email=escape(current['email'], quote=True), store_links=store_links(config)).encode()
    content = ('<div class="legal-top"><p class="eyebrow">Dein Konto · Deine Entscheidung</p><h1>Konto löschen</h1>'
               '<p>Du kannst dein Music 2 Dance 2-Konto jederzeit löschen.</p></div><article class="legal-document">'
               '<section><h2>Direkt in der App</h2><p>Öffne <strong>Account &amp; preferences</strong>, melde dich an und '
               'wähle <strong>Delete account</strong>. Bestätige die Löschung im Dialog.</p></section>'
               '<section><h2>Ohne Zugriff auf die App</h2><p>Sende eine Löschanfrage möglichst von der registrierten '
               'E-Mail-Adresse an <a href="mailto:' + escape(current['email'], quote=True)
               + '?subject=Music%202%20Dance%202%20%E2%80%93%20Kontol%C3%B6schung">'
               + escape(current['email']) + '</a>. Nenne die E-Mail-Adresse des betroffenen Kontos. '
               'Wir prüfen deine Berechtigung, bevor wir Daten löschen. Sende uns niemals dein Passwort.</p></section>'
               '<section><h2>Was wird gelöscht?</h2><p>Das Konto einschließlich zugehöriger Sitzungen, Einstellungen, '
               'Verlauf und aktueller Bewertungen. Die Deinstallation allein löscht das Serverkonto nicht. '
               'Gelöschte Daten können noch bis zum Ablauf der 30-tägigen Sicherungsfrist in Backups enthalten sein. '
               'Gesetzlich erforderliche Aufbewahrung bleibt vorbehalten.</p><p>Details stehen in der '
               '<a href="/privacy/">Datenschutzerklärung</a>.</p></section></article>')
    result['account-deletion/index.html'] = page('Konto löschen', 'So löschst du dein Music 2 Dance 2-Konto und zugehörige Daten.',
        '/account-deletion/', content, current, site_url).encode()
    result['404.html'] = page('Seite nicht gefunden', 'Diese Seite wurde nicht gefunden.', '/404.html',
        '<div class="error-page"><p class="eyebrow">404</p><h1>Hier spielt gerade keine Musik.</h1>'
        '<p>Die angefragte Seite gibt es nicht.</p><a class="button" href="/">Zur Startseite ↗</a></div>', current, site_url).encode()
    urls = ['/', '/imprint/', '/privacy/', '/terms/', '/account-deletion/']
    result['sitemap.xml'] = ('<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        + ''.join('<url><loc>' + escape(site_url + path) + '</loc></url>' for path in urls) + '</urlset>\n').encode()
    result['robots.txt'] = f'User-agent: *\nAllow: /\nSitemap: {site_url}/sitemap.xml\n'.encode()
    for asset in (WEBSITE / 'assets').iterdir():
        if asset.is_file() and not asset.is_symlink():
            result[f'assets/{asset.name}'] = asset.read_bytes()
    return result


def build(output=None, check=False):
    target = Path(output) if output else WEBSITE / 'dist'
    expected = outputs()
    for relative, content in expected.items():
        destination = target / relative
        if check:
            if not destination.exists() or destination.read_bytes() != content:
                raise ValueError(f'Website build is missing or stale: {relative}')
        else:
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(content)
    return len(expected)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    print(f'Website: {build(args.output, args.check)} files {"verified" if args.check else "built"}.')
