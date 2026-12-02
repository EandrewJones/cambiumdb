#!/bin/bash
# EC2 userdata template. Do not run directly: render-userdata.sh substitutes the
# @...@ placeholders. The instance role must allow both buckets (see README.md).
exec > /var/log/bench.log 2>&1
set -x
STD=@STD@
EXP=@EXP@
export AWS_DEFAULT_REGION=@REGION@
export AWS_REGION=@REGION@
export CAMBIUMDB_S3_REGION=@REGION@
cd /root

# Results go to the standard bucket; uploaded after every step so a crash or the
# watchdog still leaves the partial data behind.
up() { aws s3 cp /var/log/bench.log s3://$STD/results/bench.log; aws s3 cp /root/res s3://$STD/results/ --recursive; }

# Watchdog: upload what exists and power off, whatever the run is doing.
(sleep @WATCHDOG@; echo WATCHDOG; up; shutdown -h now) &

(
set -x
mkdir -p res bin
for f in cambiumdb-demo s3_aws_test_storage s3_aws_test_engine; do
  aws s3 cp s3://$STD/artifacts/$f bin/$f && chmod +x bin/$f || exit 1
done

lscpu | head -20 > res/cpu.txt
uname -a >> res/cpu.txt
TOKEN=$(curl -s -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token)
curl -s -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/placement/availability-zone-id >> res/cpu.txt
echo >> res/cpu.txt
up

for pair in "std:$STD" "exp:$EXP"; do
  n=${pair%%:*}; b=${pair#*:}
  seq=0
  # run <name> <timeout secs> <command...>: output to res/<label>-<seq>-<name>.txt
  run() {
    name=$1; limit=$2; shift 2
    seq=$((seq + 1))
    f=$(printf 'res/%s-%02d-%s.txt' "$n" "$seq" "$name")
    echo "=== $n $seq $name"
    timeout "$limit" "$@" > "$f" 2>&1
    echo "exit $?" >> "$f"
    up
  }

  run walkthrough 300 ./bin/cambiumdb-demo walkthrough --backend "s3:$b"
  run test-storage 300 env CAMBIUMDB_AWS_TEST_BUCKETS="$b" ./bin/s3_aws_test_storage --nocapture
  run test-engine 300 env CAMBIUMDB_AWS_TEST_BUCKETS="$b" ./bin/s3_aws_test_engine --nocapture

  for rate in 100 1000 5000; do
    for win in 0 10 50 100; do
      run "bench-r$rate-w$win" 90 ./bin/cambiumdb-demo bench --backend "s3:$b" \
        --rate "$rate" --secs 20 --window-ms "$win"
    done
  done

  for paths in 10000 100000 1000000; do
    run "cold-start-$paths" 600 ./bin/cambiumdb-demo cold-start --backend "s3:$b" \
      --paths "$paths" --tail-segments 100 --tail-bytes 65536 --repeats 3
  done
done
) && echo done > res/DONE || echo failed > res/FAILED
up
shutdown -h now
