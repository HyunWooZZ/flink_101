# The jobs as their own levels want them, without what the raid adds.
for l in L6-one-receipt L9-ask-outside L13-the-hot-player; do
  rsync -a --checksum --no-times "solutions/$l/final/" "levels/$l/"
done
