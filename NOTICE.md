# Notice

loup-rabbitmq is a port of RabbitMQ to Loup and is derived from RabbitMQ's source code
(https://github.com/rabbitmq/rabbitmq-server, tag v4.4.2).

RabbitMQ is Copyright (c) 2007-2026 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc.
and/or its subsidiaries. RabbitMQ and its core plugins are distributed under the Mozilla Public License 2.0
(`LICENSE-MPL-RabbitMQ`); some of its OCF files are under the Apache License 2.0 (`LICENSE-APACHE2`).

The files of this repository are distributed under the Mozilla Public License 2.0 (`LICENSE`), as the files they are
derived from. Files under `tests/upstream/` are upstream's own, unchanged, under the licence each one names.

Libraries that RabbitMQ builds on (Ra, Khepri, Horus, Osiris and others) have licences and copyright holders of their
own. A module ported from one of them names its origin and licence in its header comment, and is listed here.

- `source/ra/`: Ra 3.2.0 (https://github.com/rabbitmq/ra), Copyright (c) 2017-2026 Broadcom, under the Mozilla Public
  License 2.0 (and, at your choice, the Apache License 2.0).
- `source/osiris/`: Osiris 1.14.1 (https://github.com/rabbitmq/osiris), Copyright (c) 2007-2025 Broadcom, under the
  Mozilla Public License 2.0 (and, at your choice, the Apache License 2.0).
- `source/rabbitmq_prometheus/prometheus_text_format.loup`: prometheus.erl 6.1.1 (https://github.com/prometheus-erl/prometheus.erl),
  Copyright (c) 2016 Ilya Khaprov, (c) 2025 Nelson Vides, under the MIT License
  (`source/rabbitmq_prometheus/LICENSE-MIT-prometheus`).
- `source/syslog/`: syslog 4.0.0 (https://github.com/schlagert/syslog), Copyright (c) 2011 Travelping GmbH, (c) 2013-2018 Tobias
  Schlager, under the MIT License (`source/syslog/LICENSE-MIT`).
- `source/systemd/`: systemd 0.6.1 for Erlang (https://github.com/hauleth/erlang-systemd), Copyright 2019 Łukasz Niemier, under the
  Apache License 2.0 (`LICENSE-APACHE2`).

- `source/loup_pcre/unicode_categories.loup` and `unicode_properties.loup` are made from the Unicode Character Database, Copyright (c)
  1991-present Unicode, Inc., under the Unicode License v3 (`source/loup_pcre/LICENSE-UNICODE`).

The web pages of the management interface, `source/rabbitmq_management/www/`, are RabbitMQ's own, unchanged. With them come
libraries of others, whose licences are in `source/rabbitmq_management/LICENSE*`: ExplorerCanvas (Apache 2.0), base64.js (BSD), EJS,
Flot, Sammy and jQuery (MIT); and oidc-client-ts (https://github.com/authts/oidc-client-ts, Apache 2.0, `LICENSE-APACHE2`).

The pages of the examples, `source/rabbitmq_web_stomp_examples/www/`,
    are RabbitMQ's own too; `stomp.umd.min.js` among them is a part
of STOMP.js (https://github.com/stomp-js/stompjs, Apache 2.0, `source/rabbitmq_web_stomp_examples/LICENSE-APL2-StompJS`).
So are those in `source/rabbitmq_web_mqtt_examples/www/`; `mqttws31.js` among them is a part of the Paho project
(https://eclipse.org/paho/clients/js/), Copyright (c) 2013 IBM Corp., under the Eclipse Public License 1.0 and the Eclipse
Distribution License 1.0 (`source/rabbitmq_web_mqtt_examples/LICENSE-EDL-Paho`).

The executable of a release also contains the runtime and library code of Loup, Copyright (c) Code Craft AI LLC, which is linked into every
compiled Loup program. That code stays under Loup's own license; it may be passed on as part of this program, and no license is needed to run it.

This project is not affiliated with or endorsed by Broadcom. RabbitMQ is a trademark of Broadcom Inc.
