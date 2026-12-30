# makes authorities and certificates of every kind of key
cd "$1" || exit 1
newkey() { case $2 in rsa) openssl genpkey -quiet -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out $1.key;; p256) openssl ecparam -name prime256v1 -genkey -noout -out $1.key;; p384|p521) openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-${2#p} -out $1.key;; ed) openssl genpkey -algorithm ED25519 -out $1.key;; pss) openssl genpkey -quiet -algorithm RSA-PSS -pkeyopt rsa_keygen_bits:2048 -out $1.key;; esac 2>/dev/null; }
newkey ca rsa; openssl req -x509 -new -key ca.key -subj "/CN=Test CA/O=Loup" -days 3650 -out ca.pem -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
newkey other rsa; openssl req -x509 -new -key other.key -subj "/CN=Other CA" -days 3650 -out other.pem 2>/dev/null
sign() { # name signer ext days
 openssl req -new -key $1.key -subj "/CN=$1/O=Loup" -out $1.csr 2>/dev/null
 printf "$3" > $1.ext; openssl x509 -req -in $1.csr -CA $2.pem -CAkey $2.key -CAcreateserial -days ${4:-365} -extfile $1.ext -out $1.crt 2>/dev/null; }
newkey mid p256; openssl req -new -key mid.key -subj "/CN=Mid CA" -out mid.csr 2>/dev/null; printf "basicConstraints=critical,CA:TRUE\nkeyUsage=keyCertSign" > mid.ext; openssl x509 -req -in mid.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 -extfile mid.ext -out mid.pem 2>/dev/null
SAN="subjectAltName=DNS:localhost,DNS:*.example.org,IP:127.0.0.1\n"
for k in rsa p256 p384 p521 ed pss; do newkey s_$k $k; sign s_$k ca "$SAN"extendedKeyUsage=serverAuth; newkey c_$k $k; sign c_$k ca extendedKeyUsage=clientAuth; done
newkey deep p256; sign deep mid "$SAN"; cat mid.pem >> deep.crt
newkey bad rsa; sign bad other "$SAN"
newkey named rsa; sign named ca "subjectAltName=DNS:elsewhere"
newkey old rsa; openssl req -new -key old.key -subj /CN=old -out old.csr 2>/dev/null; echo "$SAN" | sed 's/\\n//' > old.ext; openssl x509 -req -in old.csr -CA ca.pem -CAkey ca.key -CAcreateserial -not_before 20200101000000Z -not_after 20210101000000Z -extfile old.ext -out old.crt 2>/dev/null || (python3 - ) <<'P'
import datetime
from cryptography import x509
from cryptography.x509.oid import NameOID
from cryptography.hazmat.primitives import hashes,serialization as s
ca=x509.load_pem_x509_certificate(open("ca.pem","rb").read()); k=s.load_pem_private_key(open("ca.key","rb").read(),None); own=s.load_pem_private_key(open("old.key","rb").read(),None)
c=x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,"old")])).issuer_name(ca.subject).public_key(own.public_key()).serial_number(77).not_valid_before(datetime.datetime(2020,1,1)).not_valid_after(datetime.datetime(2021,1,1)).add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]),False).sign(k,hashes.SHA256())
open("old.crt","wb").write(c.public_bytes(s.Encoding.PEM))
P
# who may not sign, signs all the same
newkey fake p256; cp c_rsa.crt c_rsa.pem; cp c_rsa.crt c_rsa_ca.pem; openssl req -new -key fake.key -subj /CN=fake -out fake.csr 2>/dev/null; printf "$SAN" > fake.ext
openssl x509 -req -in fake.csr -CA c_rsa.crt -CAkey c_rsa.key -CAcreateserial -days 365 -extfile fake.ext -out fake.crt 2>/dev/null; cat c_rsa.crt >> fake.crt; rm c_rsa.pem c_rsa_ca.pem
# an authority whose own certificates may be only one step away, and one more step
newkey near p256; openssl req -new -key near.key -subj "/CN=Near CA" -out near.csr 2>/dev/null; printf "basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=keyCertSign" > near.ext; openssl x509 -req -in near.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 -extfile near.ext -out near.pem 2>/dev/null
newkey next p256; openssl req -new -key next.key -subj "/CN=Next CA" -out next.csr 2>/dev/null; printf "basicConstraints=critical,CA:TRUE\nkeyUsage=keyCertSign" > next.ext; openssl x509 -req -in next.csr -CA near.pem -CAkey near.key -CAcreateserial -days 365 -extfile next.ext -out next.pem 2>/dev/null
newkey far p256; sign far next "$SAN"; cat next.pem near.pem >> far.crt
newkey close p256; sign close near "$SAN"; cat near.pem >> close.crt
# one with another signature
python3 - <<'P'
import base64
d=bytearray(base64.b64decode("".join(open("s_rsa.crt").read().split("\n")[1:-2]))); d[-9]^=1
open("forged.crt","w").write("-----BEGIN CERTIFICATE-----\n"+base64.encodebytes(d).decode()+"-----END CERTIFICATE-----\n")
P
cp s_rsa.key forged.key
# keys that a password protects
for c in aes-128-cbc aes-192-cbc aes-256-cbc; do for h in hmacWithSHA1 hmacWithSHA256 hmacWithSHA512; do openssl pkcs8 -topk8 -in s_rsa.key -v2 $c -v2prf $h -passout pass:open-me -out locked_${c}_$h.key; done; openssl rsa -in s_rsa.key -traditional -$c -passout pass:open-me -out locked_${c}_old.key 2>/dev/null; done
openssl ec -in s_p256.key -aes256 -passout pass:open-me -out locked_ec_old.key 2>/dev/null
openssl pkcs8 -topk8 -in s_rsa.key -v2 des3 -passout pass:open-me -out locked_des3.key; openssl pkcs8 -topk8 -in s_rsa.key -v2 des3 -v2prf hmacWithSHA1 -passout pass:open-me -out locked_des3_sha1.key
openssl rsa -in s_rsa.key -traditional -des3 -passout pass:open-me -out locked_des3_old.key 2>/dev/null
old="-provider legacy -provider default"
openssl pkcs8 -topk8 -in s_rsa.key $old -v1 PBE-MD5-DES -passout pass:open-me -out locked_md5_des.key; openssl pkcs8 -topk8 -in s_rsa.key $old -v1 PBE-SHA1-DES -passout pass:open-me -out locked_sha1_des.key
openssl rsa -in s_rsa.key $old -traditional -des -passout pass:open-me -out locked_des_old.key 2>/dev/null
# authorities that may only vouch for some names: limit NAME CONSTRAINTS; who NAME AUTHORITY SUBJECT NAMES
limit() { newkey $1 p256; openssl req -new -key $1.key -subj "/CN=$1 CA" -out $1.csr 2>/dev/null; printf "basicConstraints=critical,CA:TRUE\nkeyUsage=keyCertSign\nnameConstraints=critical,@n\n[n]\n$2\n[dn]\nO=Loup\n[dn2]\nO=Other\n" > $1.ext
 openssl x509 -req -in $1.csr -CA ${3:-ca}.pem -CAkey ${3:-ca}.key -CAcreateserial -days 365 -extfile $1.ext -out $1.pem 2>/dev/null; }
who() { newkey $1 p256; openssl req -new -key $1.key -subj "$3" -out $1.csr 2>/dev/null; { [ -z "$4" ] && echo "keyUsage=digitalSignature" || echo "subjectAltName=$4"; } > $1.ext
 openssl x509 -req -in $1.csr -CA $2.pem -CAkey $2.key -CAcreateserial -days 365 -extfile $1.ext -out $1.crt 2>/dev/null; cat $2.pem >> $1.crt; [ -z "$5" ] || cat $5.pem >> $1.crt; }
limit onlyhosts "permitted;DNS.1=example.org\npermitted;DNS.2=localhost\nexcluded;DNS.1=secret.example.org"
who l_in onlyhosts "/CN=x" "DNS:localhost,DNS:a.example.org"; who l_out onlyhosts "/CN=x" "DNS:localhost,DNS:badexample.org"; who l_ex onlyhosts "/CN=x" "DNS:localhost,DNS:b.secret.example.org"
who l_star onlyhosts "/CN=x" "DNS:localhost,DNS:*.example.org"; who l_common onlyhosts "/CN=www.elsewhere.com" ""; who l_ip onlyhosts "/CN=x" "DNS:localhost,IP:9.9.9.9"
limit onlynet "permitted;IP.1=127.0.0.0/255.0.0.0\npermitted;IP.2=::1/ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"
who l_net onlynet "/CN=x" "DNS:localhost,IP:127.0.0.1,IP:::1"; who l_nonet onlynet "/CN=x" "DNS:localhost,IP:128.0.0.1"; who l_no6 onlynet "/CN=x" "DNS:localhost,IP:::2"
limit onlydir "permitted;dirName.1=dn\nexcluded;dirName.1=dn2"
who l_dir onlydir "/O=loup/CN=x" "DNS:localhost"; who l_nodir onlydir "/CN=x" "DNS:localhost"; who l_exdir onlydir "/O=Other/CN=x" "DNS:localhost"
limit onlymail "permitted;email.1=example.org\npermitted;email.2=me@other.org\npermitted;URI.1=.example.org"
who l_mail onlymail "/CN=x/emailAddress=a@example.org" "DNS:localhost,email:me@other.org,URI:amqp://u:p@h.example.org:5672/x"; who l_nomail onlymail "/CN=x" "DNS:localhost,email:you@other.org"
who l_nomail2 onlymail "/CN=x/emailAddress=a@b.example.org" "DNS:localhost"; who l_nouri onlymail "/CN=x" "DNS:localhost,URI:amqp://example.org/x"
# and one step further down
newkey below p256; openssl req -new -key below.key -subj "/CN=Below CA" -out below.csr 2>/dev/null; printf "basicConstraints=critical,CA:TRUE\nkeyUsage=keyCertSign" > below.ext; openssl x509 -req -in below.csr -CA onlyhosts.pem -CAkey onlyhosts.key -CAcreateserial -days 365 -extfile below.ext -out below.pem 2>/dev/null
who l_deep below "/CN=x" "DNS:localhost" onlyhosts; who l_nodeep below "/CN=x" "DNS:localhost,DNS:elsewhere.com" onlyhosts
rm -f *.csr *.ext *.srl; ls | wc -l
