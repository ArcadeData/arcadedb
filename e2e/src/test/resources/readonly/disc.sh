#!/bin/sh
# Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
# SPDX-License-Identifier: Apache-2.0
#
# disc.sh <rockridge|joliet|udf>: burns /data to a disc image, loop-mounts it read-only at /mnt/disc and runs the probe on it.
# Exit 42: this host cannot mount such an image.
MOUNT_UNSUPPORTED=42
mkdir -p /mnt/disc

case "$1" in
rockridge)
  xorriso -as mkisofs -quiet -R -J -joliet-long -o /tmp/disc.img /data || exit 1
  options=loop,ro
  ;;
joliet)
  # a kernel built without CONFIG_JOLIET (Docker Desktop) silently shows the 8.3 names instead: probe with a long name
  mkdir /tmp/probe && touch /tmp/probe/joliet-long-name.probe || exit 1
  xorriso -as mkisofs -quiet -J -o /tmp/probe.img /tmp/probe && mount -o loop,ro,norock /tmp/probe.img /mnt/disc || exit $MOUNT_UNSUPPORTED
  [ -e /mnt/disc/joliet-long-name.probe ] || exit $MOUNT_UNSUPPORTED
  umount /mnt/disc || exit 1
  xorriso -as mkisofs -quiet -J -joliet-long -o /tmp/disc.img /data || exit 1
  options=loop,ro,norock
  ;;
udf)
  truncate -s 200M /tmp/disc.img && mkudffs /tmp/disc.img >/dev/null || exit 1
  mount -t udf -o loop /tmp/disc.img /mnt/disc || exit $MOUNT_UNSUPPORTED
  cp -a /data/. /mnt/disc/ && umount /mnt/disc || exit 1
  options=loop,ro
  ;;
*)
  echo "unknown variant: $1"
  exit 1
  ;;
esac

mount -o "$options" /tmp/disc.img /mnt/disc || exit $MOUNT_UNSUPPORTED
grep " /mnt/disc " /proc/mounts

# without administrator privileges, as an examiner would
su arcadedb -s /bin/sh -c "java --add-modules jdk.incubator.vector -cp '/probe:/home/arcadedb/lib/*' com.arcadedb.e2e.readonly.ReadOnlyProbe check /mnt/disc/db"
