#!/bin/bash
# This runs the aggregation periodically

# If `LOG_FILE` is empty, assign it a default path and then export it so the child processes that
# get launched below (e.g. the ones that will run the Python scripts) have access to its value.
if [ -z "$LOG_FILE" ] ; then
    LOG_FILE=/tmp/agg.log
    export LOG_FILE
fi

# If `POLL_TIME` is empty, assign it a default duration (14400 seconds == 4 hours).
if [ -z "$POLL_TIME" ] ; then
    POLL_TIME=14400
fi

# Do the following things over and over until this script gets terminated:
# Write the current timestamp to the log file, launch the two Python scripts (sending their STDOUT
# and STDERR streams to the log file), and then sleep for the duration defined in `POLL_TIME`.
while true ; do
    date                                               | tee -a "$LOG_FILE"
    python -m generate_metag_metat_functional_agg 2>&1 | tee -a "$LOG_FILE"
    python -m generate_metap_functional_agg       2>&1 | tee -a "$LOG_FILE"
    echo "Sleeping for $POLL_TIME seconds..."
    sleep "$POLL_TIME"
done
