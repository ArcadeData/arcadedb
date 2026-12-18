#!/bin/sh
# Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
# SPDX-License-Identifier: Apache-2.0
#
# vhdx.sh: copies /data into the NTFS of a new VHDX image, attaches the image read-only through the nbd driver, mounts it at
# /mnt/vhdx and runs the probe on it. The disk has no partition table, unlike one made by Windows: the NTFS driver sees the
# same file system, which is what is under test.
# Exit 42: this host has no nbd driver or no NTFS driver.
MOUNT_UNSUPPORTED=42
NBD=/dev/nbd0

# the module is the host's: the container has no /lib/modules, so a host that did not load it cannot serve this test
modprobe nbd 2>/dev/null
[ -e /sys/block/nbd0 ] || exit $MOUNT_UNSUPPORTED
# the container's /dev was populated before the module was loaded
[ -b $NBD ] || mknod $NBD b 43 0 || exit $MOUNT_UNSUPPORTED

uid=$(id -u arcadedb)
gid=$(id -g arcadedb)

# NTFS driver: the kernel's, or ntfs-3g through FUSE when the kernel has none
mount_ntfs() {
  mount -t ntfs3 -o "$1,uid=$uid,gid=$gid" $NBD /mnt/vhdx && { echo "NTFS-DRIVER ntfs3 $1"; return 0; }
  ntfs-3g -o "$1,uid=$uid,gid=$gid" $NBD /mnt/vhdx && { echo "NTFS-DRIVER ntfs-3g $1"; return 0; }
  return 1
}

# the kernel reports the size of a freshly attached device a moment later: wait for it, as both mkntfs and the NTFS drivers
# fail on a device that still reports 0
wait_for_size() {
  i=0
  while [ "$(blockdev --getsize64 $NBD 2>/dev/null)" = 0 ] && [ $i -lt 20 ]; do
    i=$((i + 1))
    sleep 0.5
  done
  blockdev --getsize64 $NBD 2>&1
}

mkdir -p /mnt/vhdx
qemu-img create -q -f vhdx /tmp/disk.vhdx 200M || exit 1
qemu-nbd --connect=$NBD --format=vhdx /tmp/disk.vhdx || exit $MOUNT_UNSUPPORTED
echo "NBD-SIZE $(wait_for_size)"
mkntfs -F -Q $NBD >/dev/null || { qemu-nbd --disconnect $NBD >/dev/null; exit $MOUNT_UNSUPPORTED; }
mount_ntfs rw || { qemu-nbd --disconnect $NBD >/dev/null; exit $MOUNT_UNSUPPORTED; }
cp -a /data/. /mnt/vhdx/ && umount /mnt/vhdx || exit 1
qemu-nbd --disconnect $NBD >/dev/null || exit 1

# the image as an examiner would attach it: read-only at the block device, then read-only again at the file system
qemu-nbd --connect=$NBD --read-only --format=vhdx /tmp/disk.vhdx || exit $MOUNT_UNSUPPORTED
echo "NBD-SIZE $(wait_for_size)"
echo "NBD-READONLY $(blockdev --getro $NBD)"
mount_ntfs ro || { qemu-nbd --disconnect $NBD >/dev/null; exit $MOUNT_UNSUPPORTED; }
grep " /mnt/vhdx " /proc/mounts

listing() {
  (cd /mnt/vhdx && find . -type f | sort | xargs sha256sum)
}
listing > /tmp/before

# without administrator privileges, as an examiner would
su arcadedb -s /bin/sh -c "java --add-modules jdk.incubator.vector -cp '/probe:/home/arcadedb/lib/*' com.arcadedb.e2e.readonly.ReadOnlyProbe check /mnt/vhdx/db"
status=$?

listing > /tmp/after
if cmp -s /tmp/before /tmp/after; then
  echo "UNCHANGED"
else
  echo "FAIL the files of the image changed"
  status=1
fi

# detach cleanly: a container that dies with the image attached may never stop
umount /mnt/vhdx
qemu-nbd --disconnect $NBD >/dev/null
exit $status
