import subprocess

for image in ("vk-pairs:5", "vk-rustfs:1.1.0"):
    save = ["docker", "save", "--platform", "linux/amd64", image]
    load = ["docker", "exec", "-i", "vk-dz5-control-plane", "ctr", "-n", "k8s.io",
            "images", "import", "--platform", "linux/amd64", "-"]
    with subprocess.Popen(save, stdout=subprocess.PIPE) as process:
        subprocess.run(load, stdin=process.stdout, check=True)
        if process.wait():
            raise RuntimeError(image)
