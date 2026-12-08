FROM byconity/debian-runner

ARG APP_ROOT=/opt/byconity
WORKDIR ${APP_ROOT}

ENV PATH="${PATH}:${APP_ROOT}/bin:${APP_ROOT}/usr/breakpad/bin" \
    LD_LIBRARY_PATH="${APP_ROOT}/lib:${LD_LIBRARY_PATH}" \
    APP_ROOT="${APP_ROOT}"

# s3() over https needs a CA bundle; the base runner skips curl's recommends.
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install --no-install-recommends -y \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# config runit, see base image
RUN mkdir -p /etc/service/byconity
COPY run /etc/service/byconity/run
RUN chmod 755 /etc/service/byconity/run
COPY build_install ${APP_ROOT}
