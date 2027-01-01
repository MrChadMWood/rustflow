-- One login per kind of credential, each a member of one group role.
CREATE ROLE task_nodes LOGIN;   GRANT sales_runtime TO task_nodes;
CREATE ROLE ci LOGIN;           GRANT sales_runtime TO ci;
CREATE ROLE dashboards LOGIN;   GRANT sales_read TO dashboards;
GRANT CONNECT ON DATABASE rflow TO task_nodes, ci, dashboards;
