CREATE TABLE IF NOT EXISTS login (
    username varchar(30),
    login_time datetime
);

INSERT INTO login (username, login_time)
SELECT 'gwenshap', NOW()
WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'gwenshap');

INSERT INTO login (username, login_time)
SELECT 'tpalino', NOW()
WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'tpalino');
