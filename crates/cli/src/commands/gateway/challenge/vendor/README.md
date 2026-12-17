# Vendored ALTCHA widget

`altcha.min.js` is `dist/main/altcha.min.js` of the npm package
[`altcha`](https://www.npmjs.com/package/altcha) 3.9.0, byte for byte. It
bundles the PBKDF2 and SHA workers. `LICENSE.txt` is the package's MIT
license.

| File | SHA-256 |
| --- | --- |
| `altcha.min.js` | `7aafa044426e37fb7d57d59336e0d80d490b31eaa3c18263cf5a85cafedecd95` |
| npm tarball `altcha-3.9.0.tgz` | `b8f7bb96dbe166941c20773c7b1a519fa36195faba9968e471cb80223a189dd8` |

A public `decdn gateway` serves the widget at `/_challenge/altcha.js` from its
own binary. The whitespace hooks in `.pre-commit-config.yaml` skip this
folder, so the file stays identical to the published one.

To update it, run `npm pack altcha@<version>`, copy `package/dist/main/altcha.min.js`
and `package/LICENSE.txt` here, and update the version and both hashes above.
