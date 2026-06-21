#!/bin/sh
set -e

# set DNS directly since resolvconf doesn't work in a container (mullvad's DNS server)
echo 'nameserver 193.138.218.74' > /etc/resolv.conf 

# start microsocks proxy in the background
microsocks -i 0.0.0.0 -p 1080 &

# main process
exec python3 control_api.py
