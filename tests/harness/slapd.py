#!/usr/bin/env python3
"""An OpenLDAP server with the people and groups of upstream's rabbit_ldap_seed. Needs `slapd` and `ldap-utils` (Debian's names).
`with Slapd() as l`: `l.port`, `l.restart()`, `l.connections()`; `Slapd(tls=(certificate, key), ldaps=True)` for TLS."""
import os, shutil, subprocess, tempfile, time
from ports import free_port

SUFFIX = "dc=rabbitmq,dc=com"
ADMIN, ADMIN_PASSWORD = "cn=admin," + SUFFIX, "admin"
SCHEMAS = next((d for d in ("/etc/ldap/schema", "/etc/openldap/schema") if os.path.isdir(d)), "")
MODULES = next((d for d in ("/usr/lib/ldap", "/usr/lib/openldap") if os.path.isdir(d)), "")
PROGRAM = shutil.which("slapd") or shutil.which("slapd", path="/usr/sbin:/usr/libexec")


def person(name, last, *more):
    return ["cn=%s,ou=people,%s" % (name, SUFFIX), "objectClass: person", "cn: " + name, "sn: " + last, "userPassword: password", *more]


def account(uid, name, last, number, mail, own):
    return ["uid=%s,ou=people,%s" % (uid, SUFFIX), "objectClass: posixAccount", "objectClass: shadowAccount", "objectClass: inetOrgPerson",
        "cn: " + name, "givenName: " + name, "sn: " + last, "uid: " + own, "uidNumber: %d" % number, "gidNumber: 10000",
        "homeDirectory: /home/" + uid, "mail: " + mail, "loginShell: /bin/bash", "userPassword: password"]


def group(name, *members, cn=None):
    return ["cn=%s,ou=groups,%s" % (name, SUFFIX), "objectClass: groupOfNames", "cn: " + (cn or name)] + ["member: " + m for m in members]


def unit(name): return ["ou=%s,%s" % (name, SUFFIX), "objectClass: organizationalUnit", "ou: " + name.split(",")[0]]


def seed():
    who = lambda n: "cn=%s,ou=people,%s" % (n, SUFFIX)
    of = lambda n: "cn=%s,ou=groups,%s" % (n, SUFFIX)
    peter = "uid=peter,ou=people," + SUFFIX
    return [[SUFFIX, "objectClass: dcObject", "objectClass: organization", "dc: rabbitmq", "o: Test"], unit("people"),
        person("Bob", "Robert"), person("Dominic", "Dom"), person("Charlie", "Charlie Boy"), person("Edward", "Ed"), person("John Doe", "Doe"),
        person("Alice", "Ali", "description: can-declare-queues"), account("peter", "Peter", "Jones", 5000, "peter.jones@rabbitmq.com", "peter"),
        account("carol", "Carol", "Meyers", 655, "carol.meyers@example.com", "carol"),
        person("Jimmy", "Makes", "description: ^RMQ-foobar", "description: ^RMQ-.*$"), unit("vhosts"), unit("test,ou=vhosts"), unit("groups"),
        group("wheel", who("Alice"), who("Charlie"), who("Dominic"), peter), group("people", who("Charlie"), who("Dominic"), peter),
        group("staff", who("Charlie"), who("Dominic"), peter, cn="staff"), group("bobs", who("Bob")), group("bobs2", of("bobs")),
        group("admins", of("bobs2"), of("wheel")), group("round", of("trip")), group("trip", of("round"), who("Alice"))]


class Slapd:
    def __init__(self, tls=None, ldaps=False, idle=0):
        self.home, self.port, self.tls, self.ldaps, self.process = tempfile.mkdtemp(prefix="slapd-"), free_port(), tls, ldaps, None
        conf = ["include %s/%s.schema" % (SCHEMAS, s) for s in ("core", "cosine", "nis", "inetorgperson")]
        conf += ["pidfile %s/slapd.pid" % self.home, "modulepath " + MODULES, "moduleload back_mdb", "moduleload memberof"]
        if idle: conf.append("idletimeout %d" % idle)
        if tls: conf += ["TLSCertificateFile " + tls[0], "TLSCertificateKeyFile " + tls[1]]
        conf += ["database mdb", "suffix " + SUFFIX, "rootdn " + ADMIN, "rootpw " + ADMIN_PASSWORD, "directory %s/data" % self.home,
            "overlay memberof"]
        os.mkdir(self.home + "/data")
        with open(self.home + "/slapd.conf", "w") as f: f.write("\n".join(conf) + "\n")

    def __enter__(self):
        self.start()
        ldif = "\n\n".join("dn: " + "\n".join(e) for e in seed()) + "\n"
        self.tool("ldapadd", input=ldif)
        return self

    def __exit__(self, *x):
        self.stop()
        shutil.rmtree(self.home, ignore_errors=True)

    def url(self): return "%s://127.0.0.1:%d" % ("ldaps" if self.ldaps else "ldap", self.port)

    def tool(self, name, *args, input=None):
        r = subprocess.run([name, "-x", "-H", self.url(), "-D", ADMIN, "-w", ADMIN_PASSWORD, *args], input=input, text=True, capture_output=True,
            env=dict(os.environ, LDAPTLS_REQCERT="never"))
        if r.returncode: raise RuntimeError("%s: %s%s" % (name, r.stdout, r.stderr))
        return r.stdout

    def start(self):
        self.log = open(self.home + "/log", "a")
        self.process = subprocess.Popen([PROGRAM, "-d", "stats", "-f", self.home + "/slapd.conf", "-h", self.url()], stdout=self.log, stderr=self.log)
        for _ in range(100):
            try: return self.tool("ldapsearch", "-b", "", "-s", "base")
            except RuntimeError as e: why = e
            if self.process.poll() is not None: break
            time.sleep(0.05)
        raise RuntimeError("slapd does not start: %s\n%s" % (why, open(self.home + "/log").read()[-2000:]))

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(10)
        self.log.close()

    def said(self): return open(self.home + "/log").read()

    def connections(self):
        """How many are open now."""
        text = self.said()
        return text.count(" ACCEPT from ") - text.count(" closed")
