#!/bin/bash
# Copy this harness to every node host and fail unless all copies match.
cd "$(dirname "$0")"
want=$(cat *.py *.sh | md5sum | cut -c1-12)
for h in client1 client2 client3 client4; do
  rsync -a --exclude __pycache__ --exclude local.env --exclude '*.log' ./ $h:$WORK/manifest_fs/tools/manifest_fs_matrix/ || exit 1
  got=$(ssh $h 'cd $WORK/manifest_fs/tools/manifest_fs_matrix && cat *.py *.sh | md5sum | cut -c1-12')
  [ "$got" = "$want" ] || { echo "SYNC_MISMATCH $h"; exit 1; }
done
echo "SYNC_OK $want"
