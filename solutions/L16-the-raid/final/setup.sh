# The raid plays the learner's own jobs: take the reference solutions of the
# levels they come from.
for l in L6-one-receipt L9-ask-outside L13-the-hot-player; do
  rsync -a "solutions/$l/final/" "levels/$l/"
done
