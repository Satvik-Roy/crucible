// Package web embeds the zero-build Crucible operational dashboard assets.
package web

import "embed"

// Assets holds the embedded HTML, CSS, and JS files served by the API control plane.
//
//go:embed index.html styles.css app.js
var Assets embed.FS
