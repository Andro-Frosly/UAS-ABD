FROM apache/hadoop:3.4.2

USER root
RUN set -eux; \
    if ! command -v python3 >/dev/null 2>&1; then \
        if [ -d /etc/yum.repos.d ]; then \
            sed -i 's/mirrorlist=/#mirrorlist=/g' /etc/yum.repos.d/CentOS-*.repo; \
            sed -i 's|#baseurl=http://mirror.centos.org/centos/\$releasever/|baseurl=http://vault.centos.org/7.9.2009/|g' /etc/yum.repos.d/CentOS-*.repo; \
            yum install -y python3 && yum clean all; \
        elif command -v apt-get >/dev/null 2>&1; then \
            apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*; \
        fi; \
    fi; \
    python3 --version

USER hadoop
