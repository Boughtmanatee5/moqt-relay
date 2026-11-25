# moqt-relay
media over quic transport relay POC

## Media attribution

This project streams **Big Buck Bunny** as test content.

- **Title:** Big Buck Bunny
- **Author:** Blender Foundation — (c) copyright 2008, Blender Foundation / www.bigbuckbunny.org
- **Source:** https://download.blender.org/peach/bigbuckbunny_movies/big_buck_bunny_1080p_h264.mov
- **License:** [Creative Commons Attribution 3.0](https://creativecommons.org/licenses/by/3.0/) (CC BY 3.0)

The media file is not included in this repository (`media/` is gitignored).

### Catalog label

The video and audio tracks in the MSF catalog must both set their `label` to:

    Big Buck Bunny (c) 2008 Blender Foundation | CC BY 3.0 | www.bigbuckbunny.org

This keeps the attribution visible in any client that shows track labels.
