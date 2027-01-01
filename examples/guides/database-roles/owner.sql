-- As an administrator: the owner login, which creates the deployment.
CREATE ROLE rf_shop_owner LOGIN CREATEROLE;
REVOKE ALL ON DATABASE rflow FROM PUBLIC;
GRANT CONNECT, CREATE ON DATABASE rflow TO rf_shop_owner;
