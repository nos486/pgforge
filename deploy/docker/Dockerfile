# pgforge/bundle: the signed bundle inside an image, so that one file and
# "docker compose up" install a controller without internet (docs/offline.md).
# Built by scripts/offline-bundle.sh; the context is a folder with bundle/
# (the unpacked bundle), setup.sh, docker-compose.yml and pgforge-signing.pub.
ARG VERSION
FROM pgforge/pgforge:${VERSION}
USER root
COPY bundle /bundle
COPY setup.sh docker-compose.yml pgforge-signing.pub /setup/
ENTRYPOINT []
CMD ["sh", "/setup/setup.sh"]
