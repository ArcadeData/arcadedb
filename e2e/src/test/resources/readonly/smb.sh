#!/bin/sh
# Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
# SPDX-License-Identifier: Apache-2.0
#
# smb.sh <client-ro|server-ro>: publishes /data as an SMB share on loopback, mounts it with the CIFS client at /mnt/smb and runs
# the probe on it. client-ro: the client mounts "ro" (writes fail with EROFS). server-ro: the server publishes the share
# read-only and the client mounts it read-write (writes fail with EACCES), which is what a user on a read-only share meets.
# Exit 42: this host cannot mount a CIFS share.
MOUNT_UNSUPPORTED=42

case "$1" in
client-ro) server_read_only=no; options=guest,ro ;;
server-ro) server_read_only=yes; options=guest ;;
*)
  echo "unknown variant: $1"
  exit 1
  ;;
esac

mkdir -p /srv/smb /mnt/smb /etc/samba && cp -a /data/. /srv/smb/ && chown -R arcadedb:arcadedb /srv/smb || exit 1
cat > /etc/samba/smb.conf <<CONF
[global]
  security = user
  map to guest = Bad User
  disable netbios = yes
  smb ports = 445
  log level = 0
[share]
  path = /srv/smb
  guest ok = yes
  force user = arcadedb
  read only = $server_read_only
CONF
smbd -D || exit 1
i=0
until nc -z 127.0.0.1 445; do
  i=$((i + 1))
  [ $i -gt 20 ] && { echo "smbd did not start"; exit 1; }
  sleep 0.5
done

# mount.cifs itself: the busybox mount drops the "ro" option and the share comes up read-write
mount.cifs //127.0.0.1/share /mnt/smb -o "$options,uid=arcadedb,gid=arcadedb,vers=3.0" || exit $MOUNT_UNSUPPORTED
grep " /mnt/smb " /proc/mounts

# the share must really refuse writes: a test that ran on a writable share proves nothing. The message stays out of the log.
if su arcadedb -s /bin/sh -c "touch /mnt/smb/probe.write" 2>/dev/null; then
  echo "FAIL the share accepted a write"
  exit 1
fi
[ "$1" = server-ro ] && echo "SERVER-REFUSES-WRITE"

listing() {
  (cd /mnt/smb && find . -type f | sort | xargs sha256sum)
}
listing > /tmp/before

# without administrator privileges, as an examiner would
su arcadedb -s /bin/sh -c "java --add-modules jdk.incubator.vector -cp '/probe:/home/arcadedb/lib/*' com.arcadedb.e2e.readonly.ReadOnlyProbe check /mnt/smb/db"
status=$?

listing > /tmp/after
if cmp -s /tmp/before /tmp/after; then
  echo "UNCHANGED"
else
  echo "FAIL the files of the share changed"
  status=1
fi

# the client must let go before the server dies, or the container never stops: its processes hang on the dead share
umount /mnt/smb
pkill smbd
exit $status
