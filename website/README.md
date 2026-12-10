# Music 2 Dance 2 project website

German marketing site and public legal pages for
`https://dancesongs.vain-software.de`. Store links are intentionally not invented.

From the backend root: `python -m scripts.build_website` generates `website/dist`.
Deploy that folder through the new, isolated Nginx vhost. No JavaScript, package
installation, external fonts, analytics or database access are needed by visitors.

The archived legal JSON is exported from the Flutter app using
`dart tool/export_legal_documents.dart BACKEND_ROOT/website/legal/VERSION.json`.
Keep released revisions immutable; the build emits current pages and versioned
permalinks. When the app launches, add store links in `site.json`, update the
coming-soon copy in `index.template.html`, then rebuild.

See [the deployment guide](../docs/website-deployment.md) for TLS bootstrap,
registration evidence, migrations and the 30-day retention schedules.
