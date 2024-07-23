#!/bin/bash

# Get the list of unique market IDs
base_dir=/tmp/bf
market_ids=$(ls ${base_dir}/bf_* | cut -d'_' -f2 | sort | uniq)

# Loop through each market ID
for market_id in $market_ids; do
  count=1
  first_iteration=true

  while true; do

    # Check if the current file exists
    if $first_iteration; then
      f_name="${base_dir}/bf_${market_id}_${count}"
      echo "Processing $f_name"
      if [[ ! -f $f_name ]]; then
        break
      fi
      s_name="${base_dir}/bf_${market_id}_$((count + 1))"
      echo "Processing $s_name"

      # Check if the second file exists
      if [[ ! -f $s_name ]]; then
        rm ${f_name}
        break
      fi

      echo "Difference ${base_dir}/merged_bf_${market_id}_$((count + 1))"
      json_diff_ng file "$f_name" "${s_name}_merged" > "${base_dir}/diff_bf_${market_id}_$((count + 1))"
      echo "Difference..."

      # Update variables for the next iteration
      first_iteration=false
      f_name="${s_name}_merged"
      count=$((count + 1))
    else
      s_name="${base_dir}/bf_${market_id}_$((count + 1))"
      # Check if the next file exists
      if [[ ! -f $s_name ]]; then
        break
      fi

      json_diff_ng file "$f_name" "${s_name}_merged" > "${base_dir}/diff_bf_${market_id}_$((count + 1))"
      f_name="${s_name}_merged"
      count=$((count + 1))
    fi
  done
  # break
done


