#!/bin/bash
GB=grovefs-bench-XXXXXXXX; DB=grovefs-bench-XXXXXXXX--usw2-az1--x-s3
exec > /var/log/bench.log 2>&1
set -x
export AWS_DEFAULT_REGION=us-west-2
cd /root
up() { aws s3 cp /var/log/bench.log s3://$GB/results/bench.log; aws s3 cp /root/res s3://$GB/results/ --recursive; }
(sleep 2700; echo WATCHDOG; up; shutdown -h now) &
(
set -x
aws s3 cp s3://$GB/artifacts/storage-bench ./storage-bench && chmod +x storage-bench || exit 1
mkdir -p res
lscpu | head -20 > res/cpu.txt; uname -a >> res/cpu.txt; curl -s -H "X-aws-ec2-metadata-token: $(curl -s -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token)" http://169.254.169.254/latest/meta-data/placement/availability-zone-id >> res/cpu.txt
for pair in "std:$GB" "exp:$DB"; do
  n=${pair%%:*}; b=${pair#*:}
  run() { name=$1; shift; echo "=== $n $name"; timeout 900 ./storage-bench --endpoint "" --region us-west-2 --bucket "$b" --path-style false --run-id "$n" --out res/$n-$name.json "$@"; echo "exit $?"; up; }
  run check check
  run m1 m1
  run m2 m2 --k 2,4,8 --keys 200 --lanes 1
  run m3 m3
  run m4 m4
done
) 
echo done > res/DONE
up
shutdown -h now
