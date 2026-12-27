---
name: dashboard-screenshot
description: Retake the Grafana dashboard screenshots in the README (docs/images/grafana-dashboard.png and grafana-dashboard-top.png) from an empty dev stack. Use when dashboard panels changed, before a release that changes them, or when asked to update the README or Artifact Hub image.
---

# Retake the dashboard screenshots

`dev/screenshot/run.sh` starts the dev stack on empty storage, launches waves
of runs for 15 minutes, imports the grafana.com dashboard and writes both
images. It does not touch `dev/dagster_home` or the normal stack's volumes.

## Steps

1. Stop the normal dev stack if it is running (the ports are the same). Ask
   first if it was not started by you.
2. If panels changed, run `dev/grafana/build-grafana-com-dashboard.sh`, so the
   grafana.com JSON is current. The pictures are taken from that file.
3. Try it quickly first: `MINUTES=3 OUT=<scratch dir> dev/screenshot/run.sh`.
4. Run `dev/screenshot/run.sh` in the background. It takes over 15 minutes.
5. **Open both images and look at them.** The script cannot tell whether a
   picture is good. Check:
   - no panel says "No data" unless the dev stack has nothing for it (say
     which, and add the activity to `shoot.py` if a new panel needs it);
   - no error badge on a panel, and nothing still loading;
   - the last panel is not cut off, and there is no large empty area below it;
   - nothing private: these images are public;
   - no gap in the graphs. On WSL2 the clock can jump (`dmesg -T | grep 'Time
     jumped'`), which leaves a hole in every graph. Restart WSL and retake.
6. Show the maintainer the images before committing them.

## Keep in mind

- Keep the file names. `Chart.yaml`'s `artifacthub.io/screenshots` points at
  `grafana-dashboard.png`.
- A new panel may need new fixtures in `dev/dagster_workspace/job.py` or new
  launches in `dev/screenshot/shoot.py`.
- The images on the grafana.com listing can only be changed by hand in its UI.
