## how to run 
run `docker compose up -d` in the root project 


once all services are up. run query to grab the generated password 
` docker compose logs airflow-apiserver | Select-String -Pattern "password"`

go to default url : `http://localhost:8080/` by default 
input for username:`admin
input for password: value generated and found by the query from the log search