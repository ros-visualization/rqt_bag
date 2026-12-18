from setuptools import setup

package_name = 'rqt_bag'
setup(
    name=package_name,
    version='1.5.6',
    package_dir={'': 'src'},
    packages=['rqt_bag', 'rqt_bag.plugins'],
    data_files=[
        ('share/ament_index/resource_index/packages',
            ['resource/' + package_name]),
        ('share/' + package_name + '/resource', ['resource/bag_widget.ui']),
        ('share/' + package_name, ['index_plugins.xml', 'plugin.xml']),
        ('share/' + package_name, ['package.xml']),
        ('lib/' + package_name, ['scripts/rqt_bag'])
    ],
    install_requires=['setuptools'],
    zip_safe=True,
    author='Dirk Thomas, Aaron Blasdel, Austin Hendrix, Tim Field',
    maintainer='Michael Jeronimo',
    maintainer_email='michael.jeronimo@openrobotics.org',
    keywords=['ROS'],
    classifiers=[
        'Intended Audience :: Developers',
        'Programming Language :: Python',
        'Topic :: Software Development',
    ],
    description=(
        'rqt_bag provides a GUI plugin for displaying and replaying ROS bag files.'
    ),
    license='BSD',
    extras_require={
        'test' : [
            'pytest',
        ],
    },
    scripts=['scripts/rqt_bag'],
)
