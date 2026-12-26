# Respect user agency

When designing or reviewing a feature, ask what concrete harm each restriction or repeated prompt prevents and whether a simpler safeguard would work as well. Consider the hundredth use as well as the first.

Give people safe defaults. Explain meaningful risks briefly, then honor their informed choice about their own data and how much to trust an agent. Keep that choice within the scope and duration they chose, make it easy to revoke, and protect other people’s rights.

# Change every client together

The [desktop browser, the web app](https://github.com/nostreka/nostreka) and the [mobile app](https://github.com/nostreka/mobile) all run on Seszat. When a change adds something people can see or use, or changes the wire contracts, update every client where it makes sense in the same task. The mobile app keeps its own copy of the contracts in `packages/contracts`, so check that it still decodes what the server sends. Link the pull requests to each other, and if a client is left out, say why.
