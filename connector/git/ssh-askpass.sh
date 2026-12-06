#!/bin/sh
set -eu
exec /bin/cat -- "$BRAIDPLANE_GIT_SSH_PASSPHRASE_FILE"
