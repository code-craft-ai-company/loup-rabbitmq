# makes authorities and certificates of every kind of key
cd $1; 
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
rm -f *.csr *.ext *.srl; ls | wc -l
