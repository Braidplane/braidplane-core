"""Presentation and discovery rules specific to the Core project site."""


def on_config(config):
    config.nav.insert(1, {
        "Install Community Core": "https://github.com/Braidplane/braidplane-core/blob/main/scripts/installation/INSTALL.md"
    })
    return config


def on_post_page(output, **kwargs):
    # Project sites cannot set robots.txt at the origin root.
    return output.replace("</head>", '<meta name="robots" content="noindex,follow"></head>', 1)
